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

package backup

import (
	"errors"
	"fmt"
	"slices"
	"time"

	a "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go/internal/util/collections"
	"github.com/aerospike/backup-go/models"
)

// ConfigBackup contains configuration for the backup operation.
type ConfigBackup struct {
	// ScanPolicy applies to Aerospike scan operations made during backup and
	// restore. If nil, the Aerospike client's default policy will be used.
	ScanPolicy *a.ScanPolicy
	// Only include records that last changed before the given time (optional).
	ModBefore *time.Time
	// Only include records that last changed after the given time (optional).
	ModAfter *time.Time
	// Encryption details.
	EncryptionPolicy *EncryptionPolicy
	// Compression details.
	CompressionPolicy *CompressionPolicy
	// Secret agent config.
	SecretAgentConfig *SecretAgentConfig
	// PartitionFilters specifies the Aerospike partitions to back up.
	// Partition filters can be ranges, individual partitions,
	// or records after a specific digest within a single partition.
	// Note:
	// if not default partition filter NewPartitionFilterAll() is used,
	// each partition filter is an individual task which cannot be parallelized,
	// so you can only achieve as much parallelism as there are partition filters.
	// You may increase parallelism by dividing up partition ranges manually.
	// AfterDigest:
	// afterDigest filter can be applied with
	// NewPartitionFilterAfterDigest(namespace, digest string) (*a.PartitionFilter, error)
	// Backup records after record digest in record's partition plus all succeeding partitions.
	// Used to resume backup with last record received from previous incomplete backup.
	// This parameter will overwrite PartitionFilters.Begin value.
	// Can't be used in full backup mode.
	// Format: base64 encoded string.
	// Example: EjRWeJq83vEjRRI0VniavN7xI0U=
	PartitionFilters []*a.PartitionFilter
	// Namespace is the Aerospike namespace to back up.
	// NewDefaultBackupConfig sets it to "test", so set it explicitly unless
	// that is really the namespace you want.
	Namespace string
	// NodeList contains a list of nodes to back up.
	// <addr 1>:<port 1>[,<addr 2>:<port 2>[,...]] or <node name 1>[,<node name 2>[,...]]
	// To get the correct node address, use 'service-tls-std' if a database configured to use TLS
	// and 'service-clear-std' info command if no TLS is configured.
	// To get the node name, use the 'node:' info command.
	// Backup the given cluster nodes only.
	// If it is set, ParallelNodes automatically set to true.
	// This argument is mutually exclusive with partition-list/AfterDigest arguments.
	// For proper work, an Aerospike client should be initialized with ClientPolicy.ReplicaPolicy = a.MASTER
	NodeList []string
	// SetList is the Aerospike set to back up (optional, given an empty list,
	// all sets will be backed up).
	SetList []string
	// The list of backup bin names
	// (optional, given an empty list, all bins will be backed up)
	BinList []string
	// The list of rack ids.
	// (optional, given an empty list, all racks will be backed up)
	// For proper work, an Aerospike client should be initialized with ClientPolicy.ReplicaPolicy = a.MASTER
	RackList []int
	// ParallelRead is the number of concurrent scans to run against the Aerospike cluster.
	ParallelRead int
	// ParallelWrite is the number of concurrent backup files writing.
	ParallelWrite int
	// Don't back up any records.
	NoRecords bool
	// Don't back up any secondary indexes.
	NoIndexes bool
	// Don't back up any UDFs.
	NoUDFs bool
	// RecordsPerSecond limits backup records per second (rps) rate.
	// Will not apply rps limit if RecordsPerSecond is zero (default).
	RecordsPerSecond int
	// Bandwidth limits the backup write rate, in bytes per second.
	// The value is applied as given, with no adjustment.
	// It is measured on the encoded records handed to the writer, before
	// compression is applied, so with CompressionPolicy set the number of
	// bytes actually reaching the storage is lower than this limit.
	// Will not apply a bandwidth limit if Bandwidth is zero (default).
	Bandwidth int64
	// File size limit (in bytes) for the backup. If a backup file exceeds this
	// size threshold, a new file will be created. 0 for no file size limit.
	FileLimit uint64
	// Do not apply base-64 encoding to BLOBs: Bytes, HLL, RawMap, RawList, Vector.
	// Results in smaller backup files.
	Compact bool
	// Only include records that have no ttl set (persistent records).
	NoTTLOnly bool
	// Name of a state file that will be saved in backup directory.
	// Works only with FileLimit parameter.
	// As we reach FileLimit and close file, the current state will be saved.
	// Works only for default and/or partition backup.
	// Not work with ParallelNodes or NodeList.
	StateFile string
	// Resumes an interrupted/failed backup from where it was left off, given the .state file
	// that was generated from the interrupted/failed run.
	// Works only for default and/or partition backup. Not work with ParallelNodes or NodeList.
	Continue bool
	// How many records will be read on one iteration for continuation backup.
	// Affects size if overlap on resuming backup after an error.
	// By default, it must be zero. If any value is set, reading from Aerospike will be paginated.
	// Which affects the performance and RAM usage.
	PageSize int64
	// When using directory parameter, prepend a prefix to the names of the generated files.
	OutputFilePrefix string
	// MetricsEnabled indicates whether backup metrics collection and reporting are enabled.
	MetricsEnabled bool
	// ScanThrottlingTimeout is the maximum backoff duration between throttled scan batches.
	// This is a Go time.Duration (e.g. time.Second).
	ScanThrottlingTimeout time.Duration
}

// defaultNamespace is the namespace NewDefaultBackupConfig sets.
const defaultNamespace = "test"

// NewDefaultBackupConfig returns a new ConfigBackup with default values.
// Note that Namespace defaults to "test" rather than to an empty string.
func NewDefaultBackupConfig() *ConfigBackup {
	return &ConfigBackup{
		PartitionFilters: []*a.PartitionFilter{NewPartitionFilterAll()},
		ParallelRead:     1,
		ParallelWrite:    1,
		Namespace:        defaultNamespace,
		ScanPolicy:       a.NewScanPolicy(),
	}
}

// isProcessedByNodes determines whether the backup is parallelized by nodes.
func (c *ConfigBackup) isProcessedByNodes() bool {
	return len(c.NodeList) > 0 || len(c.RackList) > 0
}

// isDefaultPartitionFilter checks if the default filter is set.
func (c *ConfigBackup) isDefaultPartitionFilter() bool {
	return len(c.PartitionFilters) == 1 &&
		c.PartitionFilters[0].Begin == 0 &&
		c.PartitionFilters[0].Count == MaxPartitions &&
		c.PartitionFilters[0].Digest == nil
}

// isStateFirstRun checks if it is the first run of the backup with a state file.
func (c *ConfigBackup) isStateFirstRun() bool {
	return c.StateFile != "" && !c.Continue
}

// isStateContinueRun checks if we continue backup from a state file.
func (c *ConfigBackup) isStateContinue() bool {
	return c.StateFile != "" && c.Continue
}

// withoutFilter checks if the backup is done without any filter.
func (c *ConfigBackup) withoutFilter() bool {
	return c.ModAfter == nil &&
		c.ScanPolicy.FilterExpression == nil &&
		!c.isProcessedByNodes() &&
		c.isDefaultPartitionFilter()
}

// validate validates the ConfigBackup.
// Every validation failure is wrapped with [ErrInvalidConfig], so callers can
// detect configuration problems with errors.Is.
func (c *ConfigBackup) validate() error {
	if err := c.validateFields(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}

	return nil
}

// validateFields reports the first invalid field of the ConfigBackup.
// It returns a bare error: wrapping with [ErrInvalidConfig] is done once, by
// validate, to keep the message free of duplicated prefixes.
//
//nolint:gocyclo // contains a long list of validations
func (c *ConfigBackup) validateFields() error {
	if c.ParallelRead < MinParallel || c.ParallelRead > MaxParallel {
		return fmt.Errorf("parallel read must be between %d and %d, got %d",
			MinParallel, MaxParallel, c.ParallelRead)
	}

	if c.ParallelWrite < MinParallel || c.ParallelWrite > MaxParallel {
		return fmt.Errorf("parallel write must be between %d and %d, got %d",
			MinParallel, MaxParallel, c.ParallelWrite)
	}

	if c.ModBefore != nil && c.ModAfter != nil && !c.ModBefore.After(*c.ModAfter) {
		return fmt.Errorf("modified before must be strictly greater than modified after")
	}

	if c.isProcessedByNodes() && !c.isDefaultPartitionFilter() {
		return errors.New("node list or rack list cannot be combined with partition filters or after digest")
	}

	if c.PageSize > 0 && len(c.PartitionFilters) == 0 {
		return fmt.Errorf("partition filters must be set for paginated backup")
	}

	if c.RecordsPerSecond < 0 {
		return fmt.Errorf("rps value must not be negative, got %d", c.RecordsPerSecond)
	}

	if c.Bandwidth < 0 {
		return fmt.Errorf("bandwidth value must not be negative, got %d", c.Bandwidth)
	}

	if c.StateFile != "" && c.PageSize == 0 {
		return fmt.Errorf("page size must be set if saving state to state file is enabled")
	}

	if c.StateFile != "" && c.FileLimit == 0 {
		return fmt.Errorf("file limit must be set if saving state to state file is enabled")
	}

	if c.Continue && c.StateFile == "" {
		return fmt.Errorf("state file must be set if continue is enabled")
	}

	if err := c.CompressionPolicy.validate(); err != nil {
		return fmt.Errorf("compression policy invalid: %w", err)
	}

	if err := c.EncryptionPolicy.validate(); err != nil {
		return fmt.Errorf("encryption policy invalid: %w", err)
	}

	if err := c.SecretAgentConfig.validate(); err != nil {
		return fmt.Errorf("secret agent invalid: %w", err)
	}

	if slices.Contains(c.SetList, models.MonitorRecordsSetName) {
		return fmt.Errorf("mrt monitor set is not allowed for backup")
	}

	if c.ScanPolicy.ReplicaPolicy == a.PREFER_RACK && (len(c.RackList) != 0 || len(c.NodeList) != 0) {
		return fmt.Errorf("racks list or nodes list are not supported with PREFER_RACK replica policy")
	}

	if c.OutputFilePrefix == metadataFileNamePrefix {
		return fmt.Errorf("prefix is reserved for metadata files, please use another prefix")
	}

	// Duplications check.
	if len(c.NodeList) > 0 {
		if err := collections.CheckDuplicates(c.NodeList); err != nil {
			return fmt.Errorf("node list contains duplicates: %w", err)
		}
	}

	if len(c.RackList) > 0 {
		if err := collections.CheckDuplicates(c.RackList); err != nil {
			return fmt.Errorf("rack list contains duplicates: %w", err)
		}
	}

	if len(c.SetList) > 0 {
		if err := collections.CheckDuplicates(c.SetList); err != nil {
			return fmt.Errorf("set list contains duplicates: %w", err)
		}
	}

	if len(c.BinList) > 0 {
		if err := collections.CheckDuplicates(c.BinList); err != nil {
			return fmt.Errorf("bin list contains duplicates: %w", err)
		}
	}

	return nil
}
