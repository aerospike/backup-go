# End-to-end tests

End-to-end tests of the backup library. backup-go runs in-process against a real
Aerospike Enterprise node that the tests start themselves in a Docker container
([testcontainers-go](https://golang.testcontainers.org/)), writes real backup files to
local storage, and the tests read those files back to check what they hold. Docker must be
running; `make integration-up` is **not** needed.

```bash
make test-e2e
```

To split the tests over processes run at once, each with its own containers, as ABS does:

```bash
make test-e2e E2E_SHARDS=8
```

Each process gets `BACKUP_GO_E2E_SHARD=<i>/<n>` and runs its share of the tests; its output is
in `build/e2e/shard-<i>.log`. `shard.go` deals the tests: the slow ones, listed in `slowTests`
longest first, go over the shards and back, and the rest are dealt in turn. A shard that owns no
test of a suite skips the suite before it starts any container. `TestDealShards`, which needs no
Docker, checks that every test lands in exactly one shard for 1 to 16 shards and that every
`slowTests` entry names a test. At 8 shards the whole package takes about 2 min 20 s on a
laptop, against about 9 min serial.
Add a new strict backup or other slow test to `slowTests`.

To run one suite or one test, pass `-run` the runner, then the test:

```bash
go test -tags=integration -count=1 -v ./tests/e2e/ -run 'TestScanBackup/TestPartitionFilters'
```

The package carries the same `integration` build tag as the rest of the integration tests,
so `make test-integration` and `make coverage` (what CI runs) include it. Each suite starts
its own node on a host port Docker picks, so it never touches the shared server on
`127.0.0.1:3000` and can run alongside the other packages.

## Where things are

- **`*_test.go` files are the tests.** `suite_test.go` declares the suites and their
  runners; every other `*_test.go` file declares only `Test*` methods, each with a doc
  comment saying what it checks.
- **The other `.go` files are the infrastructure**: the suite base, the Aerospike
  container, seeding, running a backup (`backupToDir`, `backupToFile`), reading it back
  (`readBackupDir`, `readBackupFiles`) and the assertions. The package comment in
  [`doc.go`](doc.go) maps each file.

A test reads top to bottom as: seed what it needs (`seedRecords`, `seedIndex`, `seedUDF`),
build a config with `newBackupConfig()` and change only the fields the test is about, run the
backup, read the files back, and assert. Every test starts on an empty namespace; indexes and
UDFs a test creates are removed when it ends.

The check is on the files, not only on the job's stats: `readBackupFiles` decodes every file
with the ASB decoder, requires each to be a valid ASB file and every record to appear only
once, and `assertBackupHolds` compares the records, by digest, set and bins, with what was
seeded. Seeded records carry a random bin, so a backup from another test cannot pass.

## Adding a test

1. Every test here needs a container. A test that runs without Docker is a unit test: put
   it next to the code it tests instead.
2. Add a `Test*` method on the suite that already starts what you need, in the file for its
   area. A new area gets a new `<area>_test.go`; a new kind of cluster (security, TLS,
   several nodes) gets a new suite in `suite_test.go`.
3. Write the doc comment first: its first paragraph is the row in the table below. Name the
   gaps too: what the test deliberately does not cover, and why.
4. Anything that is not the scenario itself (a container, a fixture, a helper two tests
   share) goes in a non-test file.
5. Add the row to the table below.

## Tests

### TestScanBackup

ScanBackupSuite runs scan-based backups (`Client.Backup`) of one shared Aerospike node with
security off into local storage, and reads the files back to check what they hold. The node,
configured by `testdata/scan_aerospike.template.conf`, has two namespaces in memory: `test`, and
`e2eOther`, which a restore maps `test` to. The suite also runs the scan restores below.

| Test | What it checks |
|---|---|
| [`TestNamespace`](scan_test.go) | Backs up the whole namespace into a directory with the default config and checks that the backup holds every record of every set, with its bins, and that the job's stats count what is on disk. |
| [`TestSetList`](scan_test.go) | Backs up one set out of two and checks that only its records are in the backup. |
| [`TestBinList`](scan_test.go) | Backs up one bin out of three and checks that every record is in the backup holding only that bin. |
| [`TestFilterExpression`](scan_test.go) | Backs up with a filter expression of id >= 10 and checks that only the 20 matching records out of 30 are in the backup. |
| [`TestPartitionFilters`](scan_test.go) | Backs up two disjoint partition ranges, a quarter of the partitions each, and checks that the backup holds exactly the records whose digest falls in one of them. |
| [`TestParallel`](scan_test.go) | Backs up with 8 concurrent scans into 4 files and checks that every record lands in the backup exactly once across them. |
| [`TestFileLimit`](scan_test.go) | Backs up with a file size limit far below the size of the data and checks that the backup is split across several files, each a valid ASB file on its own, with every record in exactly one of them. |
| [`TestSingleFile`](scan_test.go) | Backs up into one named file instead of a directory and checks that the file holds every record. |
| [`TestIndexesAndUDFs`](metadata_test.go) | Backs up a namespace holding records, a secondary index and a UDF, and checks that the backup holds all three as they were created. |
| [`TestNoRecords`](metadata_test.go) | Backs up with NoRecords set and checks that the backup holds the secondary index and the UDF but no record. |
| [`TestNoIndexesNoUDFs`](metadata_test.go) | Backs up with NoIndexes and NoUDFs set and checks that the backup holds every record but neither the secondary index nor the UDF. |

### Scan restore guarantees (part 2)

The same suite restores scan backups through `Client.Restore`, in
[scan_restore_test.go](scan_restore_test.go). ABS restores scan backups this way and relies on
these rows instead of testing them again; it cites the ID, which is never reused. Each test's doc
comment starts with its ID. The integration tests at the repository root cover a plain round
trip, AES128, ZSTD, restore `BinList`, the restore's `RecordsPerSecond` and expired records;
these rows cover what they leave out. Socket and total timeouts and the node list are not
tested (FINDINGS, delegated table).

| ID | Guarantee | What ABS sets | Test |
|---|---|---|---|
| SR-1 | `CREATE_ONLY` writes only the records that do not exist: a record updated since the backup keeps its live value, a deleted one comes back. `RecordsExisted` counts the 15 existing records of 20 (not `RecordsFresher`, though the generation check is on), `RecordsInserted` the 5 written, on the batch writer and the single one. | ABS unique: `RecordExistsAction` `CREATE_ONLY`, `GenerationPolicy` `EXPECT_GEN_GT`, `SendKey`; `DisableBatchWrites` | `TestRestoreUnique` |
| SR-2 | `REPLACE` writes each record whole, so a bin added since the backup is gone. With the generation check, of 20 records the 5 whose live generation is lower than the backup's are replaced whole (`RecordsInserted` 5), and the 15 whose live generation is equal or higher are left as they are, added bin included (`RecordsFresher` 15). Without it, all 20 are replaced. `UPDATE` with a nil `WritePolicy` merges, so the added bin stays. Both writers. | ABS default replace: `REPLACE`, `EXPECT_GEN_GT`, `SendKey`. ABS replace with no-generation: `REPLACE`, `GenerationPolicy` `NONE`, `SendKey`. Library default: nil `WritePolicy` (`UPDATE`) | `TestRestoreReplace` |
| SR-3 | ABS's default restore writes a record only when the backup's generation is greater than the live one: of 20 records, 5 updated since keep their live values and 10 untouched keep their generation, and `RecordsFresher` counts all 15; the 5 deleted come back, counted by `RecordsInserted`. `GenerationPolicy` `NONE` writes all 20 back. Both writers. | ABS default: `UPDATE`, `EXPECT_GEN_GT`, `SendKey`. ABS with no-generation: `UPDATE`, `GenerationPolicy` `NONE`, `SendKey` | `TestRestoreGeneration` |
| SR-4 | `ExtraTTL` adds its seconds to every restored record that expires and leaves a record that never expires alone. SB-18 covers the server restore. | `ExtraTTL` | `TestRestoreExtraTTL` |
| SR-5 | `SetList` on a restore restores only the listed sets. | `SetList` | `TestRestoreSetList` |
| SR-6 | `Namespace` with `Source` and `Destination` restores the records of the backup of one namespace into another, and writes no record into the source. The secondary index is restored into the source namespace instead of the destination (FINDINGS L6); that check is skipped. | `Namespace` | `TestRestoreNamespaceMapping` |
| SR-7 | A backup encrypted with AES128 (key file) or AES256 (key in an environment variable, base64) holds no record in plain text and does not start with the ASB header. It restores with the same key, and fails with another key or none, writing no record. | `EncryptionPolicy`: `Mode`, `KeyFile`, `KeyEnv` | `TestRestoreEncryption` |
| SR-8 | A ZSTD backup is made of zstd frames and is smaller than the uncompressed one. It restores with the policy and fails without it, writing no record. ZSTD with AES256 restores too. | `CompressionPolicy` | `TestRestoreCompression` |
| SR-9 | `Compact` writes blobs unencoded instead of in base64, so the backup is smaller, and the restore gives back bytes, list and map bins as they were. | `Compact` | `TestRestoreCompact` |
| SR-10 | A restore recreates the secondary index and the UDF, and they work: a range query returns exactly the matching records once the index is built, and the UDF runs. `NoRecords` restores them and no record. `NoIndexes` restores the records and the UDF but not the index, `NoUDFs` the records and the index but not the UDF, and both together the records alone. | `NoRecords`, `NoIndexes`, `NoUDFs` | `TestRestoreIndexesAndUDFs` |
| SR-11 | `ConfigBackup.RecordsPerSecond`, the library's own limit, slows a backup of 500 records at 100 per second to at least 4.99 s, less 1 s. Only the lower bound is asserted. | `RecordsPerSecond` | `TestBackupRecordsPerSecond` |
| SR-12 | `Bandwidth` set to a quarter of a job's bytes per second makes a backup and a restore each take at least 3 s, less 1 s: the limiter lets the first second's worth through at once. Only the lower bound is asserted. | `Bandwidth` | `TestBandwidth` |

## Server-side backup guarantees (part 1)

Status: reviewed by ABS. **Implemented: SB-1 to SB-33.** It lists what backup-go's e2e tests pin about
server-side backup and restore, so that aerospike-backup-service (ABS) can rely on it instead of
testing it again. Each guarantee has a stable ID; ABS cites the ID, so an ID is never reused
or renumbered. Each guarantee has a `Test*` method on `ServerBackupSuite`, named in
the table, and its doc comment starts with the ID.

### Who tests what

backup-go owns, and these tests pin:
- building the info commands from the request structs
- parsing the server's answers
- combining several nodes' answers into one
- retries and `asinfo.ErrOutcomeUnknown`
- listing backups from `metadata.json`
- that a job does what its request says

ABS owns everything above that: its config and the mapping from its DTOs to
`RequestBackup`/`RequestRestore`, scheduling, the S3 folder per routine, which backups to
restore and in what order, strict/fuzzy refusals, retention, metrics, routine state and the
cancel sequence. ABS proves a field reached the server by reading it back from the job
status; the effect of the field is proven here.

### API under test

- `backup.ServerBackupInfo` through `Client.InfoClient()`:
  - jobs: `StartBackup`, `StartRestore`, `GetBackupStatus`, `GetRestoreStatus`
  - control: `AbortBackup`, `AbortRestore`, `OpenRestore`, `ClearRestoreStorage`
  - `PrepareRestore` is out of scope: ABS does not call it.
- `pkg/asinfo`: `ErrOutcomeUnknown`, `IsJobID`
- `pkg/server/lister`: `NewLister`, `FetchAllMetadata`, `GetMetadata`, `ErrMetadataNotFound`
- `pkg/asinfo/models`:
  - requests: `RequestCommon`, `RequestBackup`, `RequestRestore`
  - status: `ResponseBackupState`, `ResponseRestoreState`
  - state values: `BackupState`, `RestoreState`, `NamespaceState`, `ClearState`, `AbortOrigin`, `Consistency`

Storage is S3 only (`Storage: "aws-s3"`), on MinIO. The request carries `Profile` and `Endpoint`
but no keys: the node reads the profile from its own `/root/.aws/credentials`. Compression
and encryption are out of scope: the server does not support them.

### Environment

Server-side backup is not in a published image yet. `ServerBackupSuite` starts one node from
either:
- `BACKUP_GO_E2E_SERVER_IMAGE`, an image whose `asd` has server-side backup, or
- `BACKUP_GO_E2E_ASD_BINARY`, a locally built `asd` mounted into `aerospike-builder:latest`.
  It defaults to `~/work/aerospike-server/target/Linux-<arch>/bin/asd`.

Either way it also needs `BACKUP_GO_E2E_FEATURES_CONF`, an Enterprise feature key. The suite
**skips** when neither the image nor the binary is available, so `make test-e2e` keeps passing
without them. The node runs with `--preview backup-restore` and a config whose namespaces
are on file devices, since fuzzy restore needs SSD storage. MinIO is reached by the node and
the tests at the host's LAN address. This all mirrors ABS's `test/integration/serverbuild.go`.

`BACKUP_GO_E2E_REQUIRE_SERVER=1` makes a missing server build fail the suites instead of
skipping them. The `E2E tests` workflow (`.github/workflows/e2e-test.yml`) sets it, with the
newest preview image of the server branch from JFrog, and runs the package at 8 shards. Run it
by hand with `runs` above 1 to repeat the package and count each test's failures.

Run only this suite with:

```bash
go test -tags=integration -count=1 -v ./tests/e2e/ -run TestServerBackup
```

Timing on one node: a strict backup takes about 44 s (two 20 s clock-skew holds), a fuzzy one
2–4 s. Tests use **fuzzy** unless strict is what they check. Strict tests are marked in the
table.

### Guarantees

P1 is needed by ABS to drop its own tests; P2 is coverage ABS cannot get anywhere else.

| ID | Guarantee | API and fields | Policy | Pri | Test |
|---|---|---|---|---|---|
| SB-1 | A started backup runs to COMPLETE. `StartBackup` returns a job ID that `IsJobID` accepts. Polling `GetBackupStatus` ends in `COMPLETE` with `Policy` and `AchievedConsistency` = fuzzy, `RecsBackedUp` equal to the records seeded, `BytesBackedUp` > 0, `RecsReadFailed` = 0, `StartTime` ≤ `FinishTime`, and no `ErrorReason` or `AbortOrigin`. The lister's `GetMetadata` returns the job with `BackupStatusComplete`. | `StartBackup`, `GetBackupStatus`, `IsJobID`, `GetMetadata`; `Namespace`, `Storage`, `Path`, `Bucket`, `Region`, `Profile`, `Endpoint`, `Policy` | fuzzy | P1 | `TestBackupComplete` |
| SB-2 | The same with the strict policy: `COMPLETE`, `AchievedConsistency` = strict, `RecsBackedUp` ≥ the records seeded. The incremental scan may count a record twice, so the count is not exact. | as SB-1 | strict | P1 | `TestBackupCompleteStrict` |
| SB-3 | Every non-zero backup setting is echoed in the job status. | `BackupRPS`, `BackupWorkerThreads`, `BackupUploadThreads` → the same `ResponseBackupState` fields | fuzzy | P1 | `TestBackupSettingsEcho` |
| SB-4 | A zero number, empty string or nil pointer in a request is left out of the command, so the server applies its default. Pinned on the built command for every field of `RequestCommon`, `RequestBackup` and `RequestRestore`. End to end, a backup request and a restore request holding only the namespace, storage type, bucket, region and endpoint complete with the server's defaults: the server refuses an S3 request with no region ("ERROR:4:missing 's3-region'"), so the region stays; no path puts the backup at the root of the bucket, no profile reads the default profile, and both default to strict, so the restore clears the namespace. | all optional request fields | default (strict) | P1 | `TestRequestOmitsUnsetFields` (+ `TestInfoCommands_UnsetFieldsOmitted` in `pkg/asinfo`) |
| SB-5 | `SetList` backs up only the listed sets: a fuzzy restore of the backup into the emptied namespace brings back exactly their records. | `SetList` | fuzzy | P1 | `TestBackupSetList` |
| SB-6 | `BinList` backs up only the listed bins of each record. | `BinList` | fuzzy | P1 | `TestBackupBinList` |
| SB-7 | `FilterExp` backs up only the records the expression matches. | `FilterExp` | fuzzy | P1 | `TestBackupFilterExpression` |
| SB-8 | `ModifiedAfter` and `ModifiedBefore` back up only the records last updated in that window. | `ModifiedAfter`, `ModifiedBefore` | fuzzy | P1 | `TestBackupModifiedWindow` |
| SB-9 | `NoIndexes` and `NoUDFs` leave the secondary indexes and UDFs out of the backup. Without them, both are backed up and restored. Only the restored index's check is skipped: a fuzzy restore sometimes completes without the index (FINDINGS S2). The records and the UDF are checked. | `NoIndexes`, `NoUDFs` | fuzzy | P1 | `TestBackupNoIndexesNoUDFs` |
| SB-10 | `NoConfig` false uploads each node's config file with the backup, one per node, holding the node's configuration; true does not. The node uploads it while it tears the job down, before it sets `FinishTime`, so the test reads the folder once the finish time is set, with no waiting window. | `NoConfig` | fuzzy | P2 | `TestBackupNoConfig` |
| SB-11 | A failure on the server side ends the job as `ABORTED` with `AbortOrigin` = server and a non-empty `ErrorReason`, passed through verbatim. `FAILED` may come first and is not an end state: it means a node failed, and the principal then aborts the job on every node. It lasts less than a poll, so it is not asserted. The trigger is a bucket that does not exist. | `GetBackupStatus`; `State`, `AbortOrigin`, `ErrorReason` | fuzzy | P1 | `TestBackupServerFailure` |
| SB-12 | `AbortBackup` on a running job ends it as `ABORTED` with `AbortOrigin` = operator and `FinishTime` set. The job is slowed with `BackupRPS` so it is still running. | `AbortBackup`, `GetBackupStatus` | fuzzy | P1 | `TestAbortBackup` |
| SB-13 | The lister lists complete and aborted backups from their `metadata.json`. It skips a job folder without `metadata.json`, and `GetMetadata` on it returns `ErrMetadataNotFound`. `GetStatistics` counts the records, segments, indexes and UDFs of the complete backup. `IsJobID` accepts the server's job IDs and rejects other folder names. | `NewLister`, `FetchAllMetadata`, `GetMetadata`, `GetStatistics`, `IsJobID`; `Metadata`, `Statistics`, `BackupStatus*`, `AchievedConsistency*` | fuzzy | P1 | `TestListBackups` |
| SB-14 | A strict restore of one backup clears the namespace and leaves exactly the backup's data: a record written after the backup is gone. `GetRestoreStatus` ends in `COMPLETE`. Its counters are exact. A strict backup holds a record once per round that read it, and the restore reads every copy: `Total` is the backup's `RecsBackedUp`, `Applied` is the records seeded, `Filtered` is the other copies, and `FilteredNotOurs` is 0 on one node. ABS derives read, inserted and skipped from them. | `StartRestore`, `GetRestoreStatus`; `BackupIDs`, `Policy`; `Total`, `Applied`, `Filtered`, `FilteredNotOurs` | strict | P1 | `TestRestoreStrict` |
| SB-15 | A strict restore of `BackupIDs=full,incr` applies the durable deletes and updates of the second backup: the namespace holds the records as they were at it, `Deletes` counts the deletes, and `Total` is the sum of both backups' `RecsBackedUp`. | `BackupIDs` (oldest first) | strict | P1 | `TestRestoreStrictChain` |
| SB-16 | A fuzzy restore into a live namespace applies no deletes. It skips a record whose live generation is not lower than the backup's: one updated since, and one untouched too. The counters are exact: `GenerationSkipped` counts the skipped records, `Filtered` equals it, and `Applied` counts the records written back. | `StartRestore`, `GetRestoreStatus`; `Policy`; `GenerationSkipped`, `Filtered`, `Applied`, `Total` | fuzzy | P1 | `TestRestoreFuzzyIntoLive` |
| SB-17 | Every non-zero restore setting the status reports is echoed in it. That includes the fuzzy-only `MaxInflight` and `IgnoreRecordError`; ABS counts `Failed` as ignored only when `IgnoreRecordError` is set. The status has no fields for `RetryBaseIntervalMs`, `RetryMultiplier`, `RetryMaxAttempts` or `ApplyMetadataLast`: only SB-4 covers them, on the built command. | `RestoreWorkerThreads`, `RestoreDownloadThreads`, `RestoreRPS`, `ExtraTTL`, `MaxInflight`, `IgnoreRecordError` | fuzzy | P1 | `TestRestoreSettingsEcho` |
| SB-18 | `ExtraTTL` extends the expiry of every restored record that expires, and leaves records that never expire alone. `TTLExtended` counts the extended records. | `ExtraTTL`; `TTLExtended` | fuzzy | P1 | `TestRestoreExtraTTL` |
| SB-19 | `SetList` on a restore restores only the listed sets. | `SetList` (restore) | fuzzy | P1 | `TestRestoreSetList` |
| SB-20 | `AbortRestore` during a running restore ends it as `ABORTED` with `AbortOrigin` = operator, and the namespace stays gated: a write to it fails. `OpenRestore` right after the abort is valid, and the namespace then takes writes. | `AbortRestore`, `OpenRestore`, `GetRestoreStatus`; `AbortOrigin` | strict | P1 | `TestAbortRestoreThenOpen` |
| SB-21 | A strict restore into a namespace whose storage is not empty reports `Clear` = `required` while the job runs. `ClearRestoreStorage(namespace, jobID)` then releases it, and the same job goes on to `COMPLETE` with `NsState` = `NONE`. This is the flow ABS runs in `restoreJob.advance`. | `StartRestore`, `GetRestoreStatus`, `ClearRestoreStorage`; `Clear`, `NsState` | strict | P1 | `TestRestoreStrict`, with SB-14 |
| SB-22 | `ErrOutcomeUnknown` is returned only when an attempt may have reached the server. Then the returned job ID is valid for `AbortBackup`. A start the server refuses is not wrapped in it, and `asinfo.ResultCode` reads the server's result code from the error. A server answer is not an `*as.AerospikeError`, so `errors.As` to it does not reach the code. | `StartBackup`, `StartRestore`; `ErrOutcomeUnknown`, `ResultCode` | fuzzy | P1 | `TestStartRefusals` (+ the fault-injection unit tests `TestClient_sendStartBackup` and `TestRetryOnPrincipal_OutcomeUnknown` in `pkg/asinfo`) |
| SB-23 | Starting a backup or restore on an unknown namespace is refused with `INVALID_NAMESPACE`. A strict restore into a namespace with truncate state is refused with `FAIL_FORBIDDEN`, and the error holds the server's text "holds truncate state", which ABS matches. `HeldReason` = `truncate-state-live` cannot be reached on one node and moved to SB-26. | `StartBackup`, `StartRestore`; `ResultCode` | strict | P2 | `TestStartRefusals`, with SB-22 |
| SB-24 | A fuzzy backup started while another fuzzy backup of the same namespace runs is accepted, and both complete with every record. The first, slowed with `BackupRPS`, is still running when the second ends. The server has no refusal for it. | `StartBackup` | fuzzy | P2 | `TestBackupAlreadyRunning` |
| SB-25 | The server answers an abort the same whether the job runs, has ended or was never started, so `AbortBackup` and `AbortRestore` return nil, as their docs say. The status tells the cases apart: an ended job keeps the state it ended in, and an unknown job fails with `ErrNotFound`. The server remembers the abort of an unknown backup and refuses a later start with its ID. It does not remember the abort of an unknown restore: a later start with its ID runs to `COMPLETE`. | `AbortBackup`, `AbortRestore`, `GetBackupStatus`, `GetRestoreStatus` | fuzzy | P2 | `TestAbortEndedOrUnknownJob` |
| SB-26 | On two nodes, the job status combines every node's row into one: one state, and the record, byte and partition counts summed across nodes. Records updated while a strict backup's change stream runs make every node of the cold restore read the whole change stream and filter out other nodes' partitions: `FilteredNotOurs` is the change records times the other nodes, and `Total` less `FilteredNotOurs` is the backup's `RecsBackedUp`. `Applied` is exact only up to the updates: a record updated after the base round read it is applied from both copies. | `GetBackupStatus`, `GetRestoreStatus`; `RecsBackedUp`, `RecsBase`, `RecsChangeIncr`, `BytesBackedUp`, `PartitionsOwned`, `Total`, `Applied`, `Filtered`, `FilteredNotOurs` | strict | P2 | `TestMultiNodeStatus` (`TestServerMultiNode`, two nodes) |
| SB-27 | A running job reports progress that only moves forward. Sampled while a backup runs, slowed with `BackupRPS`: `ProgressPct` stays within 0–100 and never falls, `RecsBackedUp` and `BytesBackedUp` never fall, `RecsBackedUp` ends at the final count, and `RecsReadFailed` stays 0. `ProgressPct` is 100 at `COMPLETE`. While the job runs, `ProgressPct` takes at least two values strictly between 0 and 100, `RecsPerSec` is positive and at most twice the rate limit, and `BytesInPerSec` is positive. The same for a restore's `ProgressPct` and `RecsPerSec`, slowed with `RestoreRPS`. ABS's running-job state and `TestServerProgress` read these fields. | `GetBackupStatus`, `GetRestoreStatus`; `ProgressPct`, `RecsBackedUp`, `BytesBackedUp`, `RecsPerSec`, `BytesInPerSec`, `RecsReadFailed` | fuzzy | P1 | `TestRunningJobProgress` |
| SB-28 | A best-effort backup whose filter expression reads the clock, the time since a record's update or its TTL (both tested), commits from its base scan as fuzzy, and says why in `FallbackReason`, in the status and in the metadata, which has no checkpoint and a `BaseScanEndMs` within the job's run, from its `StartTime` to its `FinishTime`. Not tested: a modified-time bound alone; *run:* with only a `ModifiedAfter` bound, a best-effort backup ran as strict, took 43 s and reported no `FallbackReason`. A best-effort backup that achieves strict is not tested either, since it costs a strict backup. | `Policy` best-effort; `AchievedConsistency`, `FallbackReason`, `BaseScanEndMs` | best-effort | P1 | `TestBackupBestEffortFallback` |
| SB-29 | `GetStatistics` of a strict full backup and a strict incremental one counts what each job's final status reports: `RecordCount` is `RecsBase`, `IncrRecordCount` is `RecsQueryIncr` and non-zero, `ChangeRecordCount` is `RecsChangeIncr`, with bytes and files. The full backup's `RecordCount` is the records seeded. Nothing writes during the chain's backups, so their change counts are 0; on two nodes, where records are updated while the change stream runs, `ChangeRecordCount` is positive and `RecordCount` is again the records seeded. ABS shows these counts. | `GetStatistics`; `Statistics` | strict | P1 | `TestRestoreStrictChain`, subtest SB-29; `TestMultiNodeStatus` |
| SB-30 | The metadata of a strict chain holds what ABS builds chains from: `BackupType` full or incremental, `ModifiedAfterUnixS` as requested on the incremental and 0 on the full, `AchievedConsistency` strict, no `BaseScanEndMs`, and a `CheckpointMs` in Citrusleaf epoch milliseconds within each job's run, from its `StartTime` to its `FinishTime`, later on the incremental. | `GetMetadata`; `BackupType`, `ModifiedAfterUnixS`, `CheckpointMs`, `BaseScanEndMs` | strict | P1 | `TestRestoreStrictChain`, subtest SB-30 |
| SB-31 | A cold restore of a backup whose segments are corrupt ends `ABORTED` with `AbortOrigin` = server and an `ErrorReason`, and keeps the namespace gated. `OpenRestore` then opens it to writes. ABS opens the namespace on this path. | `StartRestore`, `GetRestoreStatus`, `OpenRestore`; `NsState` | strict | P1 | `TestAbortRestoreThenOpen`, subtest SB-31 |
| SB-32 | A fuzzy restore of `BackupIDs=full,incr`, both strict, into an emptied namespace applies the durable deletes and updates of the second backup. Unlike SB-16, where a fuzzy restore of one backup applies no deletes, a chain carries the deletes it recorded. `Deletes` counts each tombstone copy: the incremental backup holds one per round that read it, so the test pins a range, from the deletes (one round read each) to twice them (both rounds did). *Run:* 20 for 10 deletes, where the strict restore of the same chain counts 10 (FINDINGS S1). ABS restores a full backup and the strict backups after it as one job of either policy. | `BackupIDs`, `Policy` fuzzy; `Deletes`, `BackupEntries` | fuzzy | P1 | `TestRestoreStrictChain`, subtest SB-32 |
| SB-33 | FAILED is not where a job ends. A node that fails the job reports FAILED with no finish time, and the job goes on: on one node it ends `ABORTED` with `AbortOrigin` = server and a finish time. *Run:* a backup goes INIT, FAILED, ABORTED; a cold restore of corrupt segments ACTIVE, FAILED, ABORTED. The library calls FAILED final (FINDINGS L7); ABS must not stop polling there. | `GetBackupStatus`, `GetRestoreStatus`; `State`, `FinishTime`, `AbortOrigin` | fuzzy, strict | P1 | `TestBackupServerFailure`; `TestAbortRestoreThenOpen`, subtest SB-31 |

The values ABS switches on are asserted literally wherever a test observes them, so a rename
fails here first:
- `BackupState`: `COMPLETE`, `FAILED`, `ABORTED`, `BASE_SCAN_ACTIVE`
- `RestoreState`: `ACTIVE`, `COMPLETE`, `FAILED`, `ABORTED`, `ABORTING`
- `NamespaceState`: `NONE`, `PREPARING`
- `ClearState`: `required`
- `AbortOrigin`: `operator`, `server`
- policy and consistency: `strict`, `fuzzy`

### Decisions

- **SB-25:** the plan had an abort of an ended or unknown job return an error that wraps
  `errclass.ErrNotFound`. The server answers `ok` to both, and the abort of an unknown backup
  is not a no-op: it keeps a late start with that ID from running. Returning `ErrNotFound`
  would take a status read that races that start, so the abort methods return the server's
  answer and their docs say to read the status. A late restore start is not kept from
  running; ABS is told.
- **SB-22:** a refused start was retried 4 times, about 7 s, under the default retry policy.
  A `ShouldRetry` predicate built on `asinfo.ResultCode` stops that. The tests keep the
  default.
- **SB-23:** P2 is accepted, though ABS sees a refused strict restore take about 113 s under
  its retry policy. On one node, a truncate is refused while a restore runs, and a strict
  restore is refused at start once truncate state exists, so `HeldReason` cannot be reached.
  It moved to SB-26.
- **SB-24:** the plan expected a refusal. The server runs both backups.
- **SB-26:** `HeldReason` = `truncate-state-live` was moved here from SB-23 but has no test:
  there is no known way to give one node truncate state that the principal does not see. It
  is in FINDINGS.md.
- **SB-16:** the plan said a fresher record is skipped. The node also skips a record whose
  live generation equals the backup's, so `GenerationSkipped` counts the untouched records
  too, and the test pins that.
- **SB-21:** a strict restore into a namespace that still holds records always clears its
  storage, so `TestRestoreStrict` covers SB-14 and SB-21 with one strict backup.
- **SB-11:** only a non-empty `ErrorReason` passed through verbatim is pinned. ABS asserts the
  server's wording itself. The tests do not treat `FAILED` as an end state: a job can still
  go on to `ABORTED`, or to `COMPLETE` when it can commit after the failure.
- **Environment variables:** `BACKUP_GO_E2E_*` only. ABS's `ABS_IT_*` names are not read. Both
  default to the same local paths.
- **CI:** the `E2E tests` workflow runs the whole package, the server suites with
  `BACKUP_GO_E2E_REQUIRE_SERVER=1` against the newest preview image from JFrog (see
  [Environment](#environment)). It needs the repository variable `JF_ARTIFACTORY_REGISTRY_URL`
  and the `FEATURES_CONF` secret, set by a repository admin (FINDINGS C1); until then it fails
  on every push. Fork pull requests get no OIDC token and Dependabot runs get no Actions
  secrets: both run without the server suites, and the job summary says why. `make coverage`,
  which the `Tests` workflow runs, has no server build and skips the server suites.
