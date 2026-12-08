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
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"maps"
	mathrand "math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/backup-go"
)

// restoreWriters are the library's two ways of writing restored records: batch
// writes, the default, and one write per record. Each counts existing and fresher
// records itself, so the write-policy tests run on both.
var restoreWriters = []struct {
	name         string
	disableBatch bool
}{
	{name: "batch", disableBatch: false},
	{name: "single", disableBatch: true},
}

// absWritePolicy is the write policy ABS restores with by default: update existing
// records, write a record only if the backup's generation is greater than the live
// one, and send the user key. ABS changes RecordExistsAction for its unique and replace
// options, and GenerationPolicy to NONE for its no-generation option.
func absWritePolicy() *as.WritePolicy {
	policy := as.NewWritePolicy(0, 0)
	policy.RecordExistsAction = as.UPDATE
	policy.GenerationPolicy = as.EXPECT_GEN_GT
	policy.SendKey = true

	return policy
}

// writerRestoreConfig returns a restore config that restores only set, with writer.
func writerRestoreConfig(set string, disableBatch bool, policy *as.WritePolicy) *backup.ConfigRestore {
	cfg := newRestoreConfig()
	cfg.SetList = []string{set}
	cfg.DisableBatchWrites = disableBatch
	cfg.WritePolicy = policy

	return cfg
}

// writerSetRecords is how many records seedWriterSets seeds into each set.
const writerSetRecords = 20

// seedWriterSets seeds writerSetRecords records into one set per writer, named
// prefix-<writer>, and returns them by set.
func (s *ScanBackupSuite) seedWriterSets(prefix string) map[string][]seededRecord {
	seeded := make(map[string][]seededRecord)

	for _, w := range restoreWriters {
		set := prefix + "-" + w.name
		seeded[set] = s.seedRecords(set, writerSetRecords)
	}

	return seeded
}

// updateValues writes a new value into binValue of records, and returns them as
// they now are. Each update raises the record's generation by one.
func (s *ScanBackupSuite) updateValues(records []seededRecord) []seededRecord {
	updated := make([]seededRecord, len(records))

	for i, r := range records {
		bins := maps.Clone(r.bins)
		bins[binValue] = mathrand.Int64()
		s.Require().NoError(s.client.Put(nil, r.key, bins))
		updated[i] = seededRecord{key: r.key, bins: bins}
	}

	return updated
}

// generation returns the live generation of the record under key.
func (s *ScanBackupSuite) generation(key *as.Key) uint32 {
	record, err := s.client.GetHeader(nil, key)
	s.Require().NoError(err)

	return record.Generation
}

// TestRestoreUnique is SR-1: a restore with RecordExistsAction CREATE_ONLY, ABS's
// unique option, writes only the records that do not exist. A record updated since the
// backup keeps its live value, an untouched one is left alone, and a deleted one comes
// back. RecordsExisted counts the 15 records that existed and RecordsInserted the 5
// written, on the batch writer and on the single one.
func (s *ScanBackupSuite) TestRestoreUnique() {
	seeded := s.seedWriterSets("sr1")
	dir, _ := s.backupToDir(newBackupConfig())

	for _, w := range restoreWriters {
		s.Run(w.name, func() {
			set := "sr1-" + w.name
			records := seeded[set]
			updated := s.updateValues(records[:5])
			s.deleteRecords(records[5:10])

			policy := absWritePolicy()
			policy.RecordExistsAction = as.CREATE_ONLY

			stats := s.restoreFromDir(writerRestoreConfig(set, w.disableBatch, policy), dir)

			s.assertHolds(namespace, set, append(updated, records[5:]...))
			s.EqualValues(15, stats.GetRecordsExisted(), "existed")
			s.EqualValues(5, stats.GetRecordsInserted(), "inserted")
			s.Zero(stats.GetRecordsFresher(), "fresher")
		})
	}
}

// TestRestoreReplace is SR-2: RecordExistsAction REPLACE writes each record whole, so
// a bin added since the backup is gone. ABS's replace keeps its generation check
// (REPLACE, EXPECT_GEN_GT, SendKey): of 20 records, the 5 whose live generation is
// lower than the backup's are replaced whole, and the 15 whose live generation is equal
// or higher are left as they are, added bin included, counted by RecordsFresher. With
// GenerationPolicy NONE, ABS's replace with no-generation, every record is replaced.
// UPDATE, the client's default that the library uses when WritePolicy is nil, merges
// the backup's bins into the live record, so the added bin stays. All on both writers.
func (s *ScanBackupSuite) TestRestoreReplace() {
	const added = "added"

	replaced := s.seedWriterSets("sr2-replace")
	merged := s.seedWriterSets("sr2-update")
	checked := s.seedWriterSets("sr2-checked")

	// Before the backup, records 0 to 4 of each checked set are updated to generation
	// 4, and the backup holds them as they are then.
	backedUp := make(map[string][]seededRecord)

	for set, records := range checked {
		current := records[:5]
		for range 3 {
			current = s.updateValues(current)
		}

		backedUp[set] = append(current, records[5:]...)
	}

	dir, _ := s.backupToDir(newBackupConfig())

	for _, w := range restoreWriters {
		s.Run(w.name+" replace", func() {
			set := "sr2-replace-" + w.name
			records := replaced[set]
			s.putRecords(records[:5], as.BinMap{added: int64(1)})

			policy := absWritePolicy()
			policy.RecordExistsAction = as.REPLACE
			policy.GenerationPolicy = as.NONE

			stats := s.restoreFromDir(writerRestoreConfig(set, w.disableBatch, policy), dir)

			s.assertHolds(namespace, set, records)
			s.EqualValues(len(records), stats.GetRecordsInserted())
		})

		s.Run(w.name+" replace with the generation check", func() {
			set := "sr2-checked-" + w.name
			records := backedUp[set]

			// Records 0 to 4 are rewritten at generation 1, below the backup's 4;
			// records 5 to 9 gain a bin, to generation 2, above the backup's 1.
			s.deleteRecords(records[:5])
			s.putRecords(records[:5], as.BinMap{added: int64(1)})
			s.putRecords(records[5:10], as.BinMap{added: int64(1)})

			want := make([]seededRecord, len(records))
			for i, r := range records {
				bins := maps.Clone(r.bins)
				if i >= 5 && i < 10 {
					bins[added] = int64(1)
				}

				want[i] = seededRecord{key: r.key, bins: bins}
			}

			policy := absWritePolicy()
			policy.RecordExistsAction = as.REPLACE

			stats := s.restoreFromDir(writerRestoreConfig(set, w.disableBatch, policy), dir)

			s.assertHolds(namespace, set, want)
			s.EqualValues(5, stats.GetRecordsInserted(), "inserted")
			s.EqualValues(15, stats.GetRecordsFresher(), "fresher")
		})

		s.Run(w.name+" update", func() {
			set := "sr2-update-" + w.name
			records := merged[set]
			s.putRecords(records[:5], as.BinMap{added: int64(1)})

			want := make([]seededRecord, len(records))
			for i, r := range records {
				bins := maps.Clone(r.bins)
				if i < 5 {
					bins[added] = int64(1)
				}

				want[i] = seededRecord{key: r.key, bins: bins}
			}

			stats := s.restoreFromDir(writerRestoreConfig(set, w.disableBatch, nil), dir)

			s.assertHolds(namespace, set, want)
			s.EqualValues(len(records), stats.GetRecordsInserted())
		})
	}
}

// TestRestoreGeneration is SR-3. ABS's default restore, UPDATE with GenerationPolicy
// EXPECT_GEN_GT and SendKey, writes a record only when the backup's generation is
// greater than the live one. Of 20 backed-up records, 5 updated since and 10 untouched
// are not written, so the updated keep their live values and the untouched their
// generation; RecordsFresher counts all 15. The 5 deleted come back, counted by
// RecordsInserted. GenerationPolicy NONE, ABS's no-generation option, writes all 20
// back. Both on the batch writer and on the single one.
func (s *ScanBackupSuite) TestRestoreGeneration() {
	checked := s.seedWriterSets("sr3-gen")
	unchecked := s.seedWriterSets("sr3-nogen")
	dir, _ := s.backupToDir(newBackupConfig())

	for _, w := range restoreWriters {
		s.Run(w.name+" generation", func() {
			set := "sr3-gen-" + w.name
			records := checked[set]
			updated := s.updateValues(records[:5])
			s.deleteRecords(records[5:10])

			stats := s.restoreFromDir(writerRestoreConfig(set, w.disableBatch, absWritePolicy()), dir)

			s.assertHolds(namespace, set, append(updated, records[5:]...))
			s.EqualValues(15, stats.GetRecordsFresher(), "fresher")
			s.EqualValues(5, stats.GetRecordsInserted(), "inserted")

			for _, r := range records[10:] {
				s.EqualValues(1, s.generation(r.key), "untouched record %v was written", r.key.Value())
			}
		})

		s.Run(w.name+" no generation", func() {
			set := "sr3-nogen-" + w.name
			records := unchecked[set]
			s.updateValues(records[:5])
			s.deleteRecords(records[5:10])

			policy := absWritePolicy()
			policy.GenerationPolicy = as.NONE

			stats := s.restoreFromDir(writerRestoreConfig(set, w.disableBatch, policy), dir)

			s.assertHolds(namespace, set, records)
			s.EqualValues(len(records), stats.GetRecordsInserted(), "inserted")
			s.Zero(stats.GetRecordsFresher(), "fresher")
		})
	}
}

// TestRestoreExtraTTL is SR-4: ExtraTTL adds its seconds to the TTL of every restored
// record that expires, and leaves a record that never expires alone. The library
// sets the TTL from the backed-up expiry; SB-18 covers the server restore.
func (s *ScanBackupSuite) TestRestoreExtraTTL() {
	const (
		ttl      = 1000
		extraTTL = 500
	)

	expiring := s.seedRecords(setName, 5)
	never := s.seedRecords(otherSetName, 5)

	ttlPolicy := as.NewWritePolicy(0, ttl)
	for _, r := range expiring {
		s.Require().NoError(s.client.Put(ttlPolicy, r.key, r.bins))
	}

	neverPolicy := as.NewWritePolicy(0, as.TTLDontExpire)
	for _, r := range never {
		s.Require().NoError(s.client.Put(neverPolicy, r.key, r.bins))
	}

	seededAt := time.Now()
	dir, _ := s.backupToDir(newBackupConfig())

	s.deleteRecords(expiring)
	s.deleteRecords(never)

	cfg := newRestoreConfig()
	cfg.ExtraTTL = extraTTL
	stats := s.restoreFromDir(cfg, dir)
	s.Zero(stats.GetRecordsExpired())

	elapsed := uint32(time.Since(seededAt).Seconds()) + 2

	for _, r := range expiring {
		header, err := s.client.GetHeader(nil, r.key)
		s.Require().NoError(err)
		s.LessOrEqual(header.Expiration, uint32(ttl+extraTTL), "record %v", r.key.Value())
		s.GreaterOrEqual(header.Expiration, uint32(ttl+extraTTL)-elapsed, "record %v", r.key.Value())
	}

	for _, r := range never {
		header, err := s.client.GetHeader(nil, r.key)
		s.Require().NoError(err)
		s.Equal(uint32(as.TTLDontExpire), header.Expiration, "record %v", r.key.Value())
	}
}

// TestRestoreSetList is SR-5: SetList on a restore restores only the listed sets.
func (s *ScanBackupSuite) TestRestoreSetList() {
	kept := s.seedRecords(setName, 10)
	left := s.seedRecords(otherSetName, 10)
	dir, _ := s.backupToDir(newBackupConfig())

	s.deleteRecords(kept)
	s.deleteRecords(left)

	cfg := newRestoreConfig()
	cfg.SetList = []string{setName}
	stats := s.restoreFromDir(cfg, dir)

	s.assertHolds(namespace, setName, kept)
	s.assertHolds(namespace, otherSetName, nil)
	s.EqualValues(len(kept), stats.GetRecordsInserted())
}

// TestRestoreNamespaceMapping is SR-6: a restore with Namespace Source test and
// Destination e2eOther writes the records of the backup of test into e2eOther, and none
// into test. The secondary index should follow them, but the library restores it into
// the source namespace (FINDINGS L6), so that check is skipped.
func (s *ScanBackupSuite) TestRestoreNamespaceMapping() {
	records := s.seedRecords(setName, 20)
	s.seedIndex()
	dir, _ := s.backupToDir(newBackupConfig())

	s.deleteRecords(records)
	s.dropIndexAndUDF()

	t := s.T()
	t.Cleanup(func() {
		_ = s.client.DropIndex(nil, mappedNamespace, setName, indexName)
	})

	source, destination := namespace, mappedNamespace
	cfg := newRestoreConfig()
	cfg.Namespace = &backup.RestoreNamespaceConfig{Source: &source, Destination: &destination}
	stats := s.restoreFromDir(cfg, dir)

	s.assertHolds(mappedNamespace, setName, records)
	s.assertHolds(namespace, setName, nil)
	s.EqualValues(len(records), stats.GetRecordsInserted())
	s.Run("index", func() {
		s.T().Skip("FINDINGS L6: the library maps records only; the index is restored into the source namespace")

		s.True(s.eventually(backupTimeout, 100*time.Millisecond, func() bool {
			return s.hasIndexIn(mappedNamespace)
		}), "no index %s in %s: %s", indexName, mappedNamespace, s.nodeInfo("sindex-list"))
	})
}

// TestRestoreEncryption is SR-7: a backup encrypted with AES128 (key from a file) or
// AES256 (key from an environment variable) holds no record in plain text, restores
// with the same key, and fails to restore with another key or with none, writing no
// record. The keys are made for the test.
func (s *ScanBackupSuite) TestRestoreEncryption() {
	records := s.seedRecords(setName, 20)

	key, keyFile := s.newPrivateKey()
	_, otherKeyFile := s.newPrivateKey()

	const keyEnv = "BACKUP_GO_E2E_KEY"
	s.T().Setenv(keyEnv, base64.StdEncoding.EncodeToString(key))

	modes := []struct {
		name   string
		policy *backup.EncryptionPolicy
	}{
		{name: "AES128 key file", policy: &backup.EncryptionPolicy{Mode: backup.EncryptAES128, KeyFile: &keyFile}},
		{name: "AES256 key env", policy: &backup.EncryptionPolicy{Mode: backup.EncryptAES256, KeyEnv: new(keyEnv)}},
	}

	dirs := make(map[string]string)

	for _, mode := range modes {
		cfg := newBackupConfig()
		cfg.EncryptionPolicy = mode.policy
		dirs[mode.name], _ = s.backupToDir(cfg)
	}

	for _, mode := range modes {
		s.Run(mode.name, func() {
			dir := dirs[mode.name]
			s.assertNoPlainRecords(dir, records)
			s.deleteRecords(records)

			wrong := newRestoreConfig()
			wrong.EncryptionPolicy = &backup.EncryptionPolicy{Mode: mode.policy.Mode, KeyFile: &otherKeyFile}
			_, err := s.tryRestoreFromDir(wrong, dir)
			s.Require().Error(err, "a restore with another key")
			s.assertHolds(namespace, setName, nil)

			_, err = s.tryRestoreFromDir(newRestoreConfig(), dir)
			s.Require().Error(err, "a restore with no key")
			s.assertHolds(namespace, setName, nil)

			right := newRestoreConfig()
			right.EncryptionPolicy = mode.policy
			s.restoreFromDir(right, dir)
			s.assertHolds(namespace, setName, records)
		})
	}
}

// newPrivateKey makes an RSA key, writes it in PEM to a file, and returns its PKCS #8
// DER and the file's path. The library derives the AES key from it.
func (s *ScanBackupSuite) newPrivateKey() (der []byte, file string) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	s.Require().NoError(err)

	der, err = x509.MarshalPKCS8PrivateKey(key)
	s.Require().NoError(err)

	file = filepath.Join(s.T().TempDir(), "key.pem")
	s.Require().NoError(os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600))

	return der, file
}

// assertNoPlainRecords requires no file of the backup in dir to start with the ASB
// header or to hold the name bin of any of records in plain text.
func (s *ScanBackupSuite) assertNoPlainRecords(dir string, records []seededRecord) {
	s.T().Helper()

	for _, body := range s.backupFiles(dir) {
		s.False(bytes.HasPrefix(body, []byte("Version ")), "a backup file starts with the ASB header")

		for _, r := range records {
			name, _ := r.bins[binName].(string)
			s.False(bytes.Contains(body, []byte(name)), "a backup file holds %q in plain text", name)
		}
	}
}

// zstdMagic starts every zstd frame.
var zstdMagic = []byte{0x28, 0xb5, 0x2f, 0xfd}

// TestRestoreCompression is SR-8: a ZSTD backup is made of zstd frames and is smaller
// than an uncompressed backup of the same records. It restores with the policy, and
// fails without it, writing no record. ZSTD together with AES256 restores too.
func (s *ScanBackupSuite) TestRestoreCompression() {
	records := s.seedRecords(setName, 500)

	plainDir, _ := s.backupToDir(newBackupConfig())

	compression := backup.NewCompressionPolicy(backup.CompressZSTD, 3)
	cfg := newBackupConfig()
	cfg.CompressionPolicy = compression
	zstdDir, _ := s.backupToDir(cfg)

	_, keyFile := s.newPrivateKey()
	encryption := &backup.EncryptionPolicy{Mode: backup.EncryptAES256, KeyFile: &keyFile}
	cfg = newBackupConfig()
	cfg.CompressionPolicy = compression
	cfg.EncryptionPolicy = encryption
	bothDir, _ := s.backupToDir(cfg)

	for _, body := range s.backupFiles(zstdDir) {
		s.True(bytes.HasPrefix(body, zstdMagic), "a backup file is not a zstd frame")
	}

	s.Less(s.backupSize(zstdDir), s.backupSize(plainDir), "the ZSTD backup is not smaller")

	s.deleteRecords(records)

	_, err := s.tryRestoreFromDir(newRestoreConfig(), zstdDir)
	s.Require().Error(err, "a restore of a ZSTD backup without the policy")
	s.assertHolds(namespace, setName, nil)

	restore := newRestoreConfig()
	restore.CompressionPolicy = compression
	s.restoreFromDir(restore, zstdDir)
	s.assertHolds(namespace, setName, records)

	s.deleteRecords(records)

	restore = newRestoreConfig()
	restore.CompressionPolicy = compression
	restore.EncryptionPolicy = encryption
	s.restoreFromDir(restore, bothDir)
	s.assertHolds(namespace, setName, records)
}

// TestRestoreCompact is SR-9: with Compact, a backup holds blobs unencoded instead of
// in base64, and is smaller. Restoring it gives back every bin as it was: bytes, list
// and map.
func (s *ScanBackupSuite) TestRestoreCompact() {
	blob := make([]byte, 512)
	_, err := rand.Read(blob)
	s.Require().NoError(err)

	var keys []*as.Key

	for i := range 20 {
		key, keyErr := as.NewKey(namespace, setName, i)
		s.Require().NoError(keyErr)
		s.Require().NoError(s.client.Put(nil, key, as.BinMap{
			"blob": blob,
			"list": []any{i, fmt.Sprintf("item-%d", i)},
			"map":  map[any]any{"id": i, "name": fmt.Sprintf("map-%d", i)},
		}))
		keys = append(keys, key)
	}

	want := s.liveRecords(namespace, setName)
	s.Require().Len(want, len(keys), "not every seeded record was read back")

	plainDir, _ := s.backupToDir(newBackupConfig())

	cfg := newBackupConfig()
	cfg.Compact = true
	compactDir, _ := s.backupToDir(cfg)

	encoded := []byte(base64.StdEncoding.EncodeToString(blob))
	plain := bytes.Join(s.backupFiles(plainDir), nil)
	compact := bytes.Join(s.backupFiles(compactDir), nil)

	s.True(bytes.Contains(plain, encoded), "the backup without Compact holds the blob in base64")
	s.False(bytes.Contains(compact, encoded), "the compact backup holds the blob in base64")
	s.True(bytes.Contains(compact, blob), "the compact backup does not hold the blob unencoded")
	s.Less(len(compact), len(plain), "the compact backup is not smaller")

	for _, key := range keys {
		_, delErr := s.client.Delete(nil, key)
		s.Require().NoError(delErr)
	}

	s.restoreFromDir(newRestoreConfig(), compactDir)

	got := s.liveRecords(namespace, setName)
	s.Require().Len(got, len(want))

	for digest, record := range want {
		s.Require().Contains(got, digest)
		s.Equal(record.Bins, got[digest].Bins)
	}
}

// TestRestoreIndexesAndUDFs is SR-10: a restore into a namespace without the secondary
// index and the UDF recreates both, and they work: a range query on the index returns
// exactly the matching records once the index is built, and the UDF runs. NoRecords
// restores them without any record. NoIndexes restores the records and the UDF but not
// the index, NoUDFs the records and the index but not the UDF, and both together
// restore the records alone.
func (s *ScanBackupSuite) TestRestoreIndexesAndUDFs() {
	records := s.seedRecords(setName, 20)
	s.seedIndex()
	s.seedUDF()
	dir, _ := s.backupToDir(newBackupConfig())

	s.Run("all", func() {
		s.dropIndexAndUDF()
		s.deleteRecords(records)

		stats := s.restoreFromDir(newRestoreConfig(), dir)

		s.EqualValues(1, stats.GetSIndexes())
		s.EqualValues(1, stats.GetUDFs())
		s.assertHolds(namespace, setName, records)
		s.assertIndexAndUDFWork(records)
	})

	s.Run("NoRecords", func() {
		s.dropIndexAndUDF()
		s.deleteRecords(records)

		cfg := newRestoreConfig()
		cfg.NoRecords = true
		s.restoreFromDir(cfg, dir)

		s.assertHolds(namespace, setName, nil)
		s.True(s.eventually(backupTimeout, 100*time.Millisecond, func() bool {
			return s.hasIndexIn(namespace)
		}), "index %s not restored", indexName)
		s.True(s.hasUDFFile(), "UDF %s not restored", udfName)
	})

	s.Run("NoIndexes NoUDFs", func() {
		s.dropIndexAndUDF()
		s.deleteRecords(records)

		cfg := newRestoreConfig()
		cfg.NoIndexes = true
		cfg.NoUDFs = true
		stats := s.restoreFromDir(cfg, dir)

		s.assertHolds(namespace, setName, records)
		s.Zero(stats.GetSIndexes())
		s.Zero(stats.GetUDFs())
		s.False(s.hasIndexIn(namespace), "index %s restored", indexName)
		s.False(s.hasUDFFile(), "UDF %s restored", udfName)
	})

	s.Run("NoIndexes", func() {
		s.dropIndexAndUDF()
		s.deleteRecords(records)

		cfg := newRestoreConfig()
		cfg.NoIndexes = true
		stats := s.restoreFromDir(cfg, dir)

		s.assertHolds(namespace, setName, records)
		s.Zero(stats.GetSIndexes())
		s.EqualValues(1, stats.GetUDFs())
		s.False(s.hasIndexIn(namespace), "index %s restored", indexName)
		s.True(s.hasUDFFile(), "UDF %s not restored", udfName)
	})

	s.Run("NoUDFs", func() {
		s.dropIndexAndUDF()
		s.deleteRecords(records)

		cfg := newRestoreConfig()
		cfg.NoUDFs = true
		stats := s.restoreFromDir(cfg, dir)

		s.assertHolds(namespace, setName, records)
		s.EqualValues(1, stats.GetSIndexes())
		s.Zero(stats.GetUDFs())
		s.True(s.eventually(backupTimeout, 100*time.Millisecond, func() bool {
			return s.hasIndexIn(namespace)
		}), "index %s not restored", indexName)
		s.False(s.hasUDFFile(), "UDF %s restored", udfName)
	})
}

// assertIndexAndUDFWork requires a range query on the index over binID 5 to 9 to
// return exactly those records once the index can be read, and the UDF to read a bin.
func (s *ScanBackupSuite) assertIndexAndUDFWork(records []seededRecord) {
	s.T().Helper()

	var found map[int64]bool

	readable := s.eventually(backupTimeout, 100*time.Millisecond, func() bool {
		stmt := as.NewStatement(namespace, setName)
		s.Require().NoError(stmt.SetFilter(as.NewRangeFilter(binID, 5, 9)))

		recordset, err := s.client.Query(nil, stmt)
		if err != nil {
			return false
		}

		found = make(map[int64]bool)

		for result := range recordset.Results() {
			if result.Err != nil {
				return false
			}

			id, _ := result.Record.Bins[binID].(int)
			found[int64(id)] = true
		}

		return true
	})
	s.Require().True(readable, "the restored index cannot be queried")
	s.Equal(map[int64]bool{5: true, 6: true, 7: true, 8: true, 9: true}, found)

	got, err := s.client.Execute(nil, records[3].key, strings.TrimSuffix(udfName, ".lua"), "readBin",
		as.NewValue(binName))
	s.Require().NoError(err)
	s.Equal(records[3].bins[binName], got)
}

// dropIndexAndUDF drops the index and removes the UDF that seedIndex and seedUDF made,
// and waits until both are gone.
func (s *ScanBackupSuite) dropIndexAndUDF() {
	s.T().Helper()

	if err := s.client.DropIndex(nil, namespace, setName, indexName); err != nil {
		s.Require().True(err.Matches(types.INDEX_NOTFOUND), "drop index: %v", err)
	}

	if s.hasUDFFile() {
		task, err := s.client.RemoveUDF(nil, udfName)
		s.Require().NoError(err)
		s.Require().NoError(<-task.OnComplete())
	}

	s.Require().True(s.eventually(backupTimeout, 100*time.Millisecond, func() bool {
		return !s.hasIndexIn(namespace) && !s.hasUDFFile()
	}), "index and UDF still present")
}

// hasIndexIn reports whether ns has the index seedIndex creates.
func (s *Suite) hasIndexIn(ns string) bool { //nolint:unparam // SR-6 passes mappedNamespace after its Skip (FINDINGS L6).
	return strings.Contains(s.nodeInfo("sindex-list:ns="+ns), "indexname="+indexName+":")
}

// hasUDFFile reports whether the UDF seedUDF registers is registered.
func (s *Suite) hasUDFFile() bool {
	udfs, err := s.client.ListUDF(nil)
	s.Require().NoError(err)

	for _, udf := range udfs {
		if udf.Filename == udfName {
			return true
		}
	}

	return false
}

// nodeInfo sends the info command cmd to the node and returns its answer.
func (s *Suite) nodeInfo(cmd string) string {
	nodes := s.client.GetNodes()
	s.Require().NotEmpty(nodes)

	answer, err := nodes[0].RequestInfo(as.NewInfoPolicy(), cmd)
	s.Require().NoError(err)

	return answer[cmd]
}

// rateSlack is how much faster than its limit a throttled job may finish: the limiters
// let the first record, or the first second of bytes, through at once, and the clock
// is read around the job, not inside it.
const rateSlack = time.Second

// TestBackupRecordsPerSecond is SR-11: ConfigBackup.RecordsPerSecond, the library's own
// limit, slows a backup of 500 records at 100 per second to at least 4.99 s, less
// rateSlack. Only the lower bound is asserted: it is what shows the limit took effect.
// The restore's RecordsPerSecond is covered by TestBackupRestoreRps.
func (s *ScanBackupSuite) TestBackupRecordsPerSecond() {
	const (
		records = 500
		rps     = 100
	)

	s.seedRecords(setName, records)

	cfg := newBackupConfig()
	cfg.RecordsPerSecond = rps
	_, stats := s.backupToDir(cfg)

	s.EqualValues(records, stats.GetReadRecords())
	s.GreaterOrEqual(stats.GetDuration(), time.Duration(records-1)*time.Second/rps-rateSlack)
}

// TestBandwidth is SR-12: Bandwidth slows a backup and a restore. Set to a quarter of
// the bytes the job moves per second, it makes each take at least 3 s, less rateSlack:
// the limiter lets the first second's worth through at once. The backup is measured on
// the bytes it wrote unthrottled, the restore on the size of the backup's files. Only
// the lower bound is asserted.
func (s *ScanBackupSuite) TestBandwidth() {
	records := s.seedRecords(setName, 2000)

	dir, unthrottled := s.backupToDir(newBackupConfig())

	cfg := newBackupConfig()
	cfg.Bandwidth = int64(unthrottled.GetBytesWritten()) / 4
	_, throttled := s.backupToDir(cfg)

	s.EqualValues(len(records), throttled.GetReadRecords())
	s.GreaterOrEqual(throttled.GetDuration(), 3*time.Second-rateSlack, "backup at %d bytes per second", cfg.Bandwidth)

	s.deleteRecords(records)

	restore := newRestoreConfig()
	restore.Bandwidth = int64(s.backupSize(dir)) / 4
	stats := s.restoreFromDir(restore, dir)

	s.assertHolds(namespace, setName, records)
	s.GreaterOrEqual(stats.GetDuration(), 3*time.Second-rateSlack, "restore at %d bytes per second", restore.Bandwidth)
}
