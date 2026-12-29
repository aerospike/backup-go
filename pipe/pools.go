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

	"github.com/aerospike/backup-go/internal/bandwidth"
	"github.com/aerospike/backup-go/models"
	"golang.org/x/sync/errgroup"
)

// Pool is a pool of chains.
// All chains in a pool are running in parallel.
// Pools are communicating via fanout.
type Pool struct {
	Chains []*Chain
	// Outputs and Inputs are mutually exclusive.
	Inputs  []chan *models.Token
	Outputs []chan *models.Token
}

// Run runs all chains in the pool.
func (p *Pool) Run(ctx context.Context) error {
	errGroup, ctx := errgroup.WithContext(ctx)

	for i := range p.Chains {
		chain := p.Chains[i]

		errGroup.Go(func() error {
			return chain.Run(ctx)
		})
	}

	return errGroup.Wait()
}

// ProcessorCreator is a function type that defines a creator for a Processor.
type ProcessorCreator func() Processor

// NewReaderPool returns a new pool of Reader and Processor chains for backup operations,
// with the specified parallelism.
func NewReaderPool(readers []Reader, pc ProcessorCreator) *Pool {
	chains := make([]*Chain, len(readers))
	outputs := make([]chan *models.Token, len(readers))

	for i := range readers {
		chains[i], outputs[i] = NewReaderChain(readers[i], pc())
	}

	return &Pool{
		Chains:  chains,
		Outputs: outputs,
	}
}

// NewWriterPool creates a new pool of Writer chains for backup operations,
// with the specified parallelism and bandwidth.
func NewWriterPool(writers []Writer, limiter *bandwidth.Limiter) *Pool {
	chains := make([]*Chain, len(writers))
	inputs := make([]chan *models.Token, len(writers))

	for i := range writers {
		chains[i], inputs[i] = NewWriterChain(writers[i], limiter)
	}

	return &Pool{
		Chains: chains,
		Inputs: inputs,
	}
}

// newConnectedWriterPool creates a new pool of Writer chains, where the chain i reads directly from inputs[i].
func newConnectedWriterPool(writers []Writer, inputs []chan *models.Token, limiter *bandwidth.Limiter) *Pool {
	chains := make([]*Chain, len(writers))

	for i := range writers {
		chains[i] = &Chain{routine: newWriterRoutine(writers[i], inputs[i], limiter)}
	}

	return &Pool{
		Chains: chains,
		Inputs: inputs,
	}
}

// Close closing channels and cleaning links.
func (p *Pool) Close() {
	// Nullify objects, so GC can free this memory.
	p.Chains = nil
	p.Inputs = nil
	p.Outputs = nil
}
