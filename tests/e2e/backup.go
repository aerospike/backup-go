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

//go:build integration

package e2e

import (
	"context"
	"path/filepath"

	"github.com/aerospike/backup-go"
	"github.com/aerospike/backup-go/io/storage/local"
	"github.com/aerospike/backup-go/io/storage/options"
	"github.com/aerospike/backup-go/models"
)

// newBackupConfig returns the library's default backup config for the test
// namespace. Tests change only the fields they are about.
func newBackupConfig() *backup.ConfigBackup {
	cfg := backup.NewDefaultBackupConfig()
	cfg.Namespace = namespace

	return cfg
}

// backupToDir runs a scan-based backup with cfg into a new, empty local
// directory, waits for it to finish, and returns the directory and the job's
// stats.
func (s *Suite) backupToDir(cfg *backup.ConfigBackup) (string, *models.BackupStats) {
	s.T().Helper()

	dir := s.T().TempDir()

	return dir, s.runBackup(cfg, options.WithDir(dir))
}

// backupToFile runs a scan-based backup with cfg into a single local file, waits
// for it to finish, and returns the file's path and the job's stats.
func (s *Suite) backupToFile(cfg *backup.ConfigBackup) (string, *models.BackupStats) {
	s.T().Helper()

	file := filepath.Join(s.T().TempDir(), "backup.asb")

	return file, s.runBackup(cfg, options.WithFile(file))
}

// runBackup runs one backup through the library into local storage built from
// storageOpts and requires it to succeed.
func (s *Suite) runBackup(cfg *backup.ConfigBackup, storageOpts ...options.Opt) *models.BackupStats {
	s.T().Helper()

	ctx, cancel := context.WithTimeout(s.T().Context(), backupTimeout)
	defer cancel()

	writer, err := local.NewWriter(ctx, storageOpts...)
	s.Require().NoError(err)

	handler, err := s.backupClient.Backup(ctx, cfg, writer, nil)
	s.Require().NoError(err)
	s.Require().NoError(handler.Wait(ctx))

	return handler.GetStats()
}
