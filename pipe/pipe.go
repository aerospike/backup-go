// Copyright 2024-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pipe

import (
	"context"
	"fmt"
	"sync"

	"github.com/aerospike/backup-go/internal/bandwidth"
	"github.com/aerospike/backup-go/models"
	"golang.org/x/sync/errgroup"
)

// Pipe is running and managing everything.
type Pipe struct {
	readPool  *Pool
	writePool *Pool
	// fanout is nil for the Fixed strategy: readers are connected to writers directly.
	fanout *Fanout
	// queues are the channels connecting readers to writers when there is no fanout.
	queues []chan *models.Token
	// Mutex used to avoid race condition on metrics check after a pipeline was stopped.
	fanMu sync.Mutex
}

// NewPipe creates a new backup/restore pipeline.
func NewPipe(
	pc ProcessorCreator,
	readers []Reader,
	writers []Writer,
	limiter *bandwidth.Limiter,
	strategy FanoutStrategy,
) (*Pipe, error) {
	if err := validateFanout(len(readers), len(writers), strategy); err != nil {
		return nil, fmt.Errorf("failed to create fanout: %w", err)
	}

	readPool := NewReaderPool(readers, pc)

	// With a one-to-one mapping there is nothing to route. Connect each reader to its
	// writer, not to pay for a relay goroutine and one more channel for every token.
	if strategy == Fixed {
		return &Pipe{
			readPool:  readPool,
			writePool: newConnectedWriterPool(writers, readPool.Outputs, limiter),
			queues:    readPool.Outputs,
		}, nil
	}

	writePool := NewWriterPool(writers, limiter)
	// Swap channels!
	// Output of readPool is an input of fanout.
	// Input of writePool is an output of fanout.
	fanout, err := NewFanout(readPool.Outputs, writePool.Inputs, strategy)
	if err != nil {
		return nil, fmt.Errorf("failed to create fanout: %w", err)
	}

	return &Pipe{
		readPool:  readPool,
		writePool: writePool,
		fanout:    fanout,
	}, nil
}

// Run starts the pipe with readers, writers and fanout.
func (p *Pipe) Run(ctx context.Context) error {
	errGroup, ctx := errgroup.WithContext(ctx)

	// Run a readers pool. Each reader in a pool has an output channel, that sends data to fanout.
	errGroup.Go(func() error {
		return p.readPool.Run(ctx)
	})

	// Run a writers pool. Each writer has an input channel in which it receives data to write.
	errGroup.Go(func() error {
		return p.writePool.Run(ctx)
	})

	// Fanout runs goroutine for each reader channel that routes messages to writers according to pipe strategy.
	if p.fanout != nil {
		errGroup.Go(func() error {
			p.fanout.Run(ctx)
			return nil
		})
	}

	return errGroup.Wait()
}

// GetMetrics returns the accumulated length for input and output channels.
// Readers connected to writers directly share a channel, it is counted as an input.
func (p *Pipe) GetMetrics() (in, out int) {
	// Lock before reading metrics from fanout.
	p.fanMu.Lock()
	defer p.fanMu.Unlock()

	if p.fanout != nil {
		return p.fanout.GetMetrics()
	}

	for _, queue := range p.queues {
		in += len(queue)
	}

	return in, 0
}

// Close clean memory for GC.
func (p *Pipe) Close() {
	if p.readPool != nil {
		p.readPool.Close()
		p.readPool = nil
	}

	if p.writePool != nil {
		p.writePool.Close()
		p.writePool = nil
	}
	// Lock before nullifying fanout.
	p.fanMu.Lock()
	defer p.fanMu.Unlock()

	p.fanout = nil
	p.queues = nil
}
