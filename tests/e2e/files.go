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
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/aerospike/backup-go/io/encoding/asb"
	"github.com/aerospike/backup-go/models"
)

// backupContents is what a backup holds, as read back from its files.
type backupContents struct {
	// files are the paths of the backup files, in directory order.
	files []string
	// records maps the hex digest of every record to the record.
	records map[string]*models.Record
	// sindexes are the secondary index definitions, in file order.
	sindexes []*models.SIndex
	// udfs are the UDFs, in file order.
	udfs []*models.UDF
}

// readBackupDir decodes every file in dir. dir must hold only backup files.
func (s *Suite) readBackupDir(dir string) *backupContents {
	s.T().Helper()

	entries, err := os.ReadDir(dir)
	s.Require().NoError(err)

	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		s.Require().Truef(entry.Type().IsRegular(), "unexpected %s in backup directory", entry.Name())
		paths = append(paths, filepath.Join(dir, entry.Name()))
	}

	return s.readBackupFiles(paths...)
}

// readBackupFiles decodes paths with the library's ASB decoder, independently of
// the library's storage readers, and requires every file to be a valid ASB file
// and every record to appear only once across them.
func (s *Suite) readBackupFiles(paths ...string) *backupContents {
	s.T().Helper()

	contents := &backupContents{
		files:   paths,
		records: make(map[string]*models.Record),
	}

	for _, path := range paths {
		s.Require().NoErrorf(asb.NewValidator().Run(path), "%s is not an ASB file", path)
		s.readBackupFile(path, contents)
	}

	return contents
}

func (s *Suite) readBackupFile(path string, contents *backupContents) {
	s.T().Helper()

	file, err := os.Open(path)
	s.Require().NoError(err)

	defer func() { _ = file.Close() }()

	decoder, err := asb.NewDecoder(file, filepath.Base(path), false, slog.New(slog.DiscardHandler))
	s.Require().NoError(err)

	for {
		token, err := decoder.NextToken()
		if errors.Is(err, io.EOF) {
			return
		}

		s.Require().NoErrorf(err, "decode %s", path)

		switch token.Type {
		case models.TokenTypeRecord:
			digest := hex.EncodeToString(token.Record.Key.Digest())
			s.Require().NotContainsf(contents.records, digest, "record %s is in the backup twice", digest)
			contents.records[digest] = token.Record
		case models.TokenTypeSIndex:
			contents.sindexes = append(contents.sindexes, token.SIndex)
		case models.TokenTypeUDF:
			contents.udfs = append(contents.udfs, token.UDF)
		case models.TokenTypeInvalid:
			s.Require().Failf("invalid token", "decode %s: invalid token", path)
		}
	}
}
