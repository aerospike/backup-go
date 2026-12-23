# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
This module is at `v0.x` and makes no API compatibility promise, so a minor bump may
change exported names. Read the entry for a release before upgrading.

Entries were reconstructed from the GitHub release notes of each tag. Follow the pull
request links for the full detail of any change.

## [Unreleased]

The server-integrated backup and restore info commands are aligned with the server
specification of the `backup*` and `restore*` commands. The feature is a server preview and
unreleased, so its API changes without a deprecation period. (BKRS-494)

### Added

- Backup and restore of the vector data type. A records file backed up from a cluster where
  at least one node supports vectors (Aerospike 8.2.1 and later) has the ASB version 3.4, whether
  or not it holds vector bins. Earlier releases of the library cannot restore such files, they fail with
  `ErrUnsupported`. (BKRS-505)
- `ClusterInfo.SupportsVectorDataType` and `asinfo.Client.SupportsVectorDataType` report whether
  at least one active node supports the vector data type. (BKRS-505)
- `RequestBackup.NoConfig` sends `no-config`, which stops the nodes from uploading their config
  file with the backup. (BKRS-494)
- `RequestRestore.HydrateReplica` sends `hydrate-replica` with the restore command. Only the
  strict (cold) policy accepts it; setting it with the fuzzy policy fails with
  `ErrInvalidConfig`. (BKRS-494)
- The typed `StorageType` with `StorageTypeFS`, `StorageTypeFA`, `StorageTypeAWS` and
  `StorageTypeAWSS3`. (BKRS-494)
- The typed `Consistency` (`ConsistencyStrict`, `ConsistencyFuzzy`) and `ResolveConsistency`,
  which reports `fuzzy` if any node does. `ResponseBackupState` reports `Policy`,
  `AchievedConsistency`, `FallbackReason`, `RecsPerSec`, `BuffersScanCap` and `LastLapMs`.
  `ResponseRestoreState` reports `SourceConsistency`, `RecsPerSec`, `LastLapMs`, `ProgressPct`,
  the record counters `Total`, `Applied`, `Deletes`, `Filtered`, `FilteredNotOurs` and `Failed`
  for both modes, `PendingQDepth`, `PendingQCap`, `HeldReason`, `MaxInflight` and
  `IgnoreRecordError`. (BKRS-494)
- `ResponseRestoreState.IsFinished` reports a job that is terminal on the node, and
  `ResponseRestoreState.HasNamespace` reports a row that names its namespace, as a stub row may
  not. (BKRS-494)
- `NamespaceStateUnknown` for `ns_state=UNKNOWN`. (BKRS-494)
- Client-side checks of rules the server enforces, failing with `ErrInvalidConfig` before the
  command is sent and without a retry: (BKRS-494)
  - every job id and backup id is 1 to 20 printable ASCII characters, with no `|`, `:`, `;`, `=`,
    `/`, space or `..`;
  - `backup-ids` holds 1 to 32 distinct ids;
  - a backup with a policy other than strict on `fs` / `fa` storage;
  - a fuzzy restore on `fs` / `fa` storage;
  - `ApplyMetadataLast` on a fuzzy restore with both `NoIndexes` and `NoUDFs` set.
- `streamers.WithPath` locates a backup written under a path (the `path` of the backup
  command): the prefix of its keys in a bucket, or a directory below the root directory of a
  local storage. Surrounding slashes are ignored, and a path leading out of the storage fails
  with `ErrInvalidConfig`. Without it the backup is looked for at the root of the storage.
  (BKRS-487)
- `Lister.GetStatistics` returns the size of a server-integrated backup in `models.Statistics`,
  from its manifests and without reading record data: the record counts of the base scan, the
  incremental scan and the change stream, the byte and file counts of its segments, and the
  number of secondary indexes and UDFs it holds. Like `GetMetadata`, it takes a backup id and
  fails with `ErrInvalidBackupID` for anything else, and with `ErrMetadataNotFound` for a backup
  that does not exist or has not finished. It counts only the manifests a restore applies, so a
  partition that changed owner or a change stream that restarted is not counted twice. The byte,
  file, index and UDF counts are exact; the record count is the base scan's, an estimate that is
  exact when no write overlaps the backup. (BKRS-478)
- `ResponseBackupState.RecsFilterExits` reports `recs_filter_exits`, the records of `RecsFiltered`
  written as exit tombstones, and `UploadPermanentFailures` reports `upload_permanent_failures`.
  `ResponseRestoreState` reports `RefTime` (`ref_time`), `FilterExits` (`filter_exits`),
  `ExitShadowed` (`exit_shadowed`), `ExitCapHit` (`exit_cap_hit`) and `NodeDone` (`node_done`) of
  a cold restore. Merged across the nodes, the counters are summed, `RefTime` is the maximum and
  `ExitCapHit` is true if it is true on any node. `NodeDone` is true if `Done` is; otherwise it
  is true only if `MissingLayoutNodes` is 0 and it is true on every node that is not a joiner,
  and false if every node is a joiner. (BKRS-598)
- `ResolveSecret` resolves a value over an existing `secretagent.Client` (see
  `NewSecretAgentClient`): like `ParseSecret`, it returns a plain value unchanged, fetches a
  `secrets:[<resource>:]<key>` reference, and returns an error of the same classes: `ErrInvalidConfig`, `ErrUnsupported`, `ErrCorruptData` or `ErrSecretAgent`.
  Before, only `ParseSecret` classified these errors, and it creates a new client and TLS
  config on every call, so a caller reusing one client had to copy the mapping. (BKRS-597)
- `pkg/server/segvalidator` reports where the records it read come from. Before, only
  `models.ValidationReport.TotalRecords` was reported, and for a backup that overlapped writes it
  could reach double the number of records the namespace held, with no way to tell why. The
  server scans every partition twice, and a record written shortly before or while the backup
  ran is saved by both rounds and again by the change stream; a restore keeps one copy. Now
  `BaseRoundRecords` counts the base round, which holds each record once,
  `IncrementalRoundRecords` the incremental round, `ChangeStreamRecords` the change stream (0
  for a fuzzy backup, which does not read it), and `UnclassifiedRecords` the query stream
  records whose round cannot be told, as for a manifest that does not record
  `num_incr_records`. `TotalRecords` stays the sum of the four. `streamers.Segment.Round` is
  the round of a query stream segment, `streamers.RoundBase`, `streamers.RoundIncremental` or
  `streamers.RoundUnknown`, told from the `num_incr_records` of its manifest.
  `models.ManifestReport.UnrecordedRecords` counts the records of the segments no manifest
  names, which a restore does not apply. (BKRS-569)
- `ResponseRestoreState.GenerationSkipped` reports `generation_skipped` of a fuzzy restore: the
  records of `Filtered` left as they are because the live record's generation is not lower than
  the backup copy's. Merged across the nodes, it is summed. (BKRS-609)
- `pkg/server/segvalidator.SegValidator.Progress` reports how far a validation run is, as a
  `models.ValidationProgress` safe to read from another goroutine while `Validate` runs: the
  segments checked out of the segments to check, the directories counted out of the directories
  to count, a percentage for each, and `Pct`, the progress of the run, which reaches 100 only
  once the run is over. Until every segment is named, a full run takes the segments to check
  from the count, or from the estimate of the streamer while it counts or when the count failed,
  and sets `SegmentsToCheckEstimated`. It takes nothing from the streamer before the streamer
  started the run, so it never reports what another run counted. A `SegValidator` runs one
  `Validate` at a time. (BKRS-573)
- `streamers.Stats` reports the count of the segments a backup holds: `Named`,
  `SegmentsCounted`, `SegmentsEstimate`, `DirectoriesToCount`, `DirectoriesCounted`, `CountDone`
  and `CountErr`, the failure of the count, or `streamers.ErrNotCounted` for a run that did not
  count and has no failure to tell why.
  `models.UnknownTotalSegments` is the `TotalSegments` of a run that could not count them.
  (BKRS-573)
- `segvalidator.WithParseSegments` turns on parsing segments record by record. A full run that
  parses also compares the records of every change stream manifest it read whole with its
  `num_records`, a recorded 0 and a manifest naming no segment included, and reports a
  difference as a manifest issue with `ErrRecordCountMismatch`. Before, only query stream
  segments were compared, against their `record_count`. `streamers.Handlers.ChangeManifest` is
  handed every change stream manifest a full run read whole, as a `streamers.ChangeManifest`.
  (BKRS-573)
- `models.ValidationReport.ManifestRecords` reports the records of the backup as its manifests
  record them, without reading a segment: `Total`, `BaseRound`, `IncrementalRound`,
  `Unclassified` and `ChangeStream` (the `num_records` of the manifest of every node a restore
  reads), for a sampled run too. `Partial` is set when the counts are short of what the backup
  holds: a manifest is broken, records no count or one that a segment cannot hold, a stream
  holds segments no manifest records, or the segments of a stream whose manifests record none
  were not counted because the storage refused to list another stream.
  `streamers.Stats.ManifestRecords` and
  `ManifestRecordsPartial` report the same from the streamer. `ValidationReport.SegmentsParsed`
  tells whether the segments were parsed, and `SkippedSegments` counts the segments not
  checked. (BKRS-573)
- `streamers.WithRetryPolicy` sets how a download of a segment or a manifest from S3 that the
  storage breaks off is retried: it is resumed from where it broke off, for the same version of
  the object (its ETag), by `io/storage/common.NewRetryableReader`. The default is
  `models.NewDefaultRetryPolicy`; nil retries nothing. A download the storage refuses to resume,
  because the object changed or it served another range, is not retried again and fails with
  that refusal. (BKRS-573)
- `streamers.Handlers.Started` is called once a run started, after `Stats` was cleared of what
  the run before it reported, and `streamers.Handlers.Finished` is handed what `Stats` reports
  of the run once it is over, before the streamer serves another run. An implementation of
  `segvalidator.Streamer` calls both: `SegValidator.Progress` takes nothing from `Stats` before
  `Started`, and the report and `Progress` take what `Finished` was handed from then on, so a
  run sharing its streamer with another `SegValidator` never reports what the other one
  counted. (BKRS-573)
- `models.RetryPolicy.ShouldRetry` is an optional predicate that tells which errors are worth
  another attempt. Before, `RetryPolicy.Do` retried every error until the attempts ran out. Now,
  if `ShouldRetry` rejects an error, `Do` stops at once and returns an error wrapping both it and
  the new `models.ErrNotRetryable`. If `ShouldRetry` is nil, every error is retried as before.
  `asinfo.ResultCode` returns the Aerospike result code an error carries, so a predicate can
  match codes such as `PARAMETER_ERROR` instead of messages. (BKRS-572)
- The new `retry` package has ready-made `ShouldRetry` predicates: `retry.Aerospike`, `retry.S3`,
  `retry.Azure` and `retry.GCP`. They stop retrying only failures known to repeat, such as
  `RECORD_TOO_BIG` or a storage answer of 404. (BKRS-572)

### Changed

- **Breaking.** `NewEncoder` and `asb.NewEncoderConfig` take a `hasVectorDataType` argument after
  `compact`. With `true`, records files are written with the ASB version 3.4. (BKRS-505)
- **Breaking.** `ClusterInfo`, and so `InfoGetter`, has a new method `SupportsVectorDataType`.
  Custom implementations must add it. (BKRS-505)
- `GetVersion` of `ClusterInfo` and `asinfo.Client` returns the lowest version among the active
  nodes only, and fails if no node is active. It used to ask inactive nodes too. This also applies
  to `SupportsBatchWrite` and to creating a client. (BKRS-505)
- A cold restore is started by `StartRestore` alone: the server gates and prepares the namespace
  on every node and starts the restore once every node is READY. (BKRS-494)
- `RequestCommon.Storage` is a `StorageType` instead of a `string`. (BKRS-494)
- `RequestRestore.RetryMaxAttempts` is an `*int`, the number of retries per record, so that `0`
  (no retry) can be sent; `nil` lets the server apply its default of 5. (BKRS-494)
- `StartBackup` and `StartRestore` check the job status before they report a failure when the
  server answers `ERROR:9` (not acknowledged in time) or `ERROR:1` (start not confirmed), as for
  an unanswered request: the job may have started. A later attempt refused because the job id is
  in use is then confirmed by the job status instead of failing. (BKRS-494)
- `StartRestore` generates the job id itself, as `StartBackup` does, and returns it:
  `ServerBackupInfo.StartRestore` and `asinfo.Client.StartRestore` return `(string, error)`.
  The id is new on every call and is returned even when the start fails, as the server may have
  accepted the job; use it with `GetRestoreStatus`, `AbortRestore`, `OpenRestore` and
  `ClearRestoreStorage`. A start that fails with an unknown outcome is confirmed by any row of
  the job id, as for a backup. (BKRS-494)
- The merged state of `ResolveBackupState` and `ResolveRestoreState`: FAILED, ABORTING or
  ABORTED on any node makes the job ABORTING while any node is not terminal, then FAILED if any
  node failed, and ABORTED otherwise. A state the package does not know, UNKNOWN included, no
  longer resolves to COMPLETE or hides a failure. (BKRS-494)
- The merged status of `MergeResponseBackupStates` and `MergeResponseRestoreStates`:
  `FinishTime` is zero while any node has not finished; `JobID` and `Namespace` are taken from
  the first row that is not a stub. `ResponseRestoreState.PidsInScope` is summed across nodes, so
  it counts each hydrated copy of a partition; `Failed` includes the records tolerated by
  `IgnoreRecordError`; `Applied` includes the durable deletes. (BKRS-494)
- `GetRestoreStatus` merges the stub rows (a job that never got its parameters, or the
  placeholder of a restarted node), so a node that failed before its parameters were known is
  not lost. A row of another namespace reports the job as not found. (BKRS-494)
- `NamespaceStateNotHosted` is renamed `NamespaceStateStub`: `ns_state=-` is reported by a stub
  row. (BKRS-494)
- The cluster principal is read from `paxos_principal` in the statistics, and from
  `cluster_principal` when it is missing. (BKRS-494)
- `backup-status` and `restore-status` replies are parsed by key, without the secret agent
  handling of other info replies, so a namespace or a job id named `secrets` no longer breaks the
  row. (BKRS-494)
- The backup id given to `streamers.NewS3` and `streamers.NewLocal` names the backup directory
  only. An id holding a `/`, or `.` or `..`, fails with `ErrInvalidConfig`: the path the backup
  was written under is given with `streamers.WithPath`. `Streamer.BackupID` reports the id
  without the path. (BKRS-487)
- `GetBackupStatus` and `GetRestoreStatus` read the statistic and state fields of the
  `backup-status` and `restore-status` replies by their new server names, which use `_` instead
  of `-` (`progress_pct`, `ns_state`, `start_time`, `recs_backed_up`, ...). The job parameters
  keep `-` (`job-id`, `backup-id`, `backup-rps`, ...). A server that still sends the old names
  is no longer supported. The fields of `ResponseBackupState` and `ResponseRestoreState` are
  unchanged. (BKRS-598)
- `streamers.WithConcurrency` bounds the requests a whole validation run starts against the
  storage, the listings counting the backup included, for both `streamers.NewS3` and
  `streamers.NewLocal`; before, every part of a run had a limit of its own. The body of a
  manifest is read outside of the limit, and `OpenSegment` downloads are not limited.
  (BKRS-573)
- An implementation of `segvalidator.Streamer` counts the segments the backup holds and
  reports them in `Stats`; the count of one that does not is taken as not done, with
  `streamers.ErrNotCounted`, and the report gives `TotalSegments` as
  `models.UnknownTotalSegments` with a warning. `Streamer.Stats` is safe to read while a run
  goes on, and a `streamers.Streamer` clears it when a run starts, so one streamer can serve
  several runs without their numbers adding up. An implementation calls `Handlers.Started` once
  it cleared them, and `Handlers.Finished` once the run is over. (BKRS-573)
- `streamers.Streamer.StreamSample` and `StreamAll` count the segments the backup holds while
  they name segments: a sample now lists every data directory of the streams a restore reads,
  so its listing grows with the backup. Both close `out` once the last segment is sent and
  return once the count is done too. A run that fails before it counts reports the failure in
  `Stats.CountErr`. (BKRS-573)
- In a full `pkg/server/segvalidator` run, `models.ValidationReport.TotalSegments` is the
  number of segments the storage holds, where it was the number of segments the run named. A
  run checks the segments the manifests record, so `CheckedSegments` exceeds it by
  `Manifests.MissingSegments` when segments are missing, and it is
  `models.UnknownTotalSegments` when the count failed. A full run looks for the segments no
  manifest names in what the count listed, so it lists every data directory once, unless the
  count gave up on a stream or the stream falls back to its data directories. (BKRS-573)
- `pkg/server/segvalidator` no longer parses segments by default. Before, every segment checked
  was parsed record by record, which costs CPU and memory. Now a segment a manifest names is
  streamed through CRC-32C and compared with the size and checksum the manifest records, so a
  corrupted byte is still found, but a record that does not parse, a record outside its
  partition and a wrong record count are found only with `WithParseSegments(true)`. Segments no
  manifest names have nothing to be compared with, so they are not downloaded: they are counted
  in `models.ValidationReport.SkippedSegments`, and the unrecorded ones in
  `Manifests.Unrecorded` as before. Without parsing, `TotalRecords`, `BaseRoundRecords`,
  `IncrementalRoundRecords`, `UnclassifiedRecords`, `ChangeStreamRecords`, `TotalBytes` and
  `Manifests.UnrecordedRecords` are 0; use `ManifestRecords` instead.
  `models.ValidationProgress.SkippedSegments` counts the skipped segments, and `CheckedPct`
  counts them as done. (BKRS-573)
- A sampled `streamers.Streamer.StreamSample` run reads every manifest a restore reads, in
  parallel, once: one manifest download per partition and per node, and no segment download.
  The same pass counts the records of the whole backup, checks every manifest the way a full
  run does and draws the sample. Before, the manifests the sample was drawn from were listed
  and downloaded a second time. The sample is drawn uniformly from every segment the manifests
  record, not from a few manifests picked out of a listing, and the same `WithSeed` gives the
  same sample whatever order the manifests are read in. The segments are sent once every
  manifest has been read, so checking starts after that rather than as the first manifests
  arrive. So
  `Stats.ManifestsFound`, `ManifestsRead`, `ManifestIssues`, `ManifestsSuperseded` and
  `EmptyNamespaces`, and the `models.ManifestReport` built from them, describe the whole backup
  in a sampled run too, where they described what the sample looked at. A sampled run now
  reports a partition with more manifests than the server restores, a namespace without query
  stream manifests and a change stream of more nodes than the server restores. A storage that
  fails to list or serve a manifest fails the run, as it fails a full run, and so does one that
  fails to list the data of a stream whose manifests record no segment, as what the stream
  holds cannot be told. `WithScanLimit` bounds only the listings of the data directories a
  stream whose manifests record no segment is sampled from; it no longer bounds the manifests
  a sample is drawn from. (BKRS-573)
- `pkg/server/segvalidator` writes the issues it finds to a writer instead of keeping them in
  the report. Before, the report held up to 1000 issues per list (`WithMaxIssues`), the
  streamer kept up to 100 manifest issues, and the rest were only counted. Now
  `segvalidator.NewSegValidator(streamer, issues, opts...)` takes a mandatory `io.Writer` (nil
  fails with `ErrInvalidConfig`), and every issue a restore would trip over is written to it as
  it is found, one `models.Issue` per line as JSON: `kind` (`segment`, `manifest` or `commit`),
  `stream`, `namespace`, `manifest`, `segment`, `commitRecord`, `recordIndex`, `offset` and
  `error`. Nothing is held in memory and nothing is capped. A run that finds nothing wrong
  writes nothing; unrecorded segments are not issues, as a restore does not read them, and are
  only counted. A commit record a restore refuses is written as soon as it is read. A read the
  storage or a stopping run broke off is not written as an issue of the segment or manifest. In
  a sampled run, every manifest a restore cannot read is written once, whether or not the
  sample drew from it. A writer that fails stops `Validate` with its error.
  `models.ValidationReport.Issues` is now the number of issues written. (BKRS-573)
- `pkg/server/segvalidator` fails with an `ErrStorage` error when the storage fails to serve
  anything of the backup it reads, once the download is retried (see
  `streamers.WithRetryPolicy`): a segment, a manifest, or the commit record. A backup that
  cannot be read is not passed for a broken one. A download that ends before the size the
  storage gave its object, or that is resumed with anything but the rest of the object, is the
  storage failing too. Before, a segment the storage failed to serve was reported as a broken
  segment, a manifest whose download a dropped connection broke off as an unusable manifest, a
  commit record the storage failed to serve as one a restore refuses, and a directory whose
  manifests the storage failed to serve again went unchecked for segments no manifest names.
  A run the caller stops fails with the error of its context, not with `ErrStorage` for a
  download the stop broke off. (BKRS-573)
- `streamers.Streamer.StreamAll` and `StreamSample` take `streamers.Handlers`, which are handed
  what a run learns as it learns it: every manifest issue (`Issue`, a `streamers.ManifestIssue`
  with its `Stream`), the commit record (`Commit`) and every change stream manifest a full run
  read whole (`ChangeManifest`). A run stops on the first error a handler returns, and returns
  it. A `streamers.Streamer` serves one run at a time: a run started while another goes on
  fails with `streamers.ErrRunning`, and so does a `SegValidator.Validate` called while another
  goes on, which leaves the progress of that one alone. `streamers.Stats.ManifestIssues` is now
  the count that was `ManifestsFailed`. (BKRS-573)
- `streamers.Streamer.StreamSample` takes `recordedOnly`. When it is set, a stream whose
  manifests record no segment is left out of the sample and its share is taken from the
  streams whose manifests do, instead of being sampled from its data directories. A
  `pkg/server/segvalidator` run without `WithParseSegments(true)` sets it, as it skips a
  segment no manifest records: before, such a run could check fewer segments than asked for,
  for example 7 out of 10, although the manifests recorded enough. (BKRS-573)
- `models.NewRetryPolicy` takes a fourth parameter, `shouldRetry`, stored in
  `RetryPolicy.ShouldRetry`. Existing calls must pass `nil` to keep retrying every error.
  (BKRS-572)
- `models.RetryPolicy` has a func field, `ShouldRetry`, so its values can no longer be compared
  with `==` or used as map keys, and `reflect.DeepEqual` reports two policies with a non-nil
  `ShouldRetry` as different. The field is skipped by JSON and YAML encoding. (BKRS-572)
- The error of `asinfo.Client.StartBackup` and `asinfo.Client.StartRestore` after a failed
  start whose status could not be read keeps the status error as text only, so `errors.Is`,
  `errors.As` and `asinfo.ResultCode` see the start error alone. (BKRS-572)
- Backups use less CPU per record, most noticeably with many small records and with a state file.
  Restore and the backup file format are not affected:
  - the state of a resumable backup is updated once per page instead of once per record;
  - with equal `ParallelRead` and `ParallelWrite`, or with a state file, readers are connected to
    writers directly. `BackupHandler.GetMetrics` then reports the records waiting between them in
    `PipelineReadQueueSize`, and `PipelineWriteQueueSize` is 0;
  - without compression, data is passed to the storage in blocks of 64 KiB. A file can exceed
    `FileLimit` by up to 64 KiB more than before, and `BackupStats.BytesWritten` is updated per block;
  - zstd compresses in the goroutine of the writer when `ParallelWrite` is at least `GOMAXPROCS`.
- `compression.NewParallelWriter` and `models.NewAerospikeRecordToken` are added for the above.

### Removed

- `ServerBackupInfo.PrepareRestore`, `asinfo.Client.PrepareRestore` and
  `RequestPrepareRestore`: the server no longer has `restore-prepare`. (BKRS-494)
- `RequestRestore.JobID`: `StartRestore` generates the job id. (BKRS-494)
- `ResponseRestoreState.IsStarted` and the fields `Ignored`, `Skipped`, `HandedOff`, `Read` and
  `Deleted`, which `restore-status` no longer reports. (BKRS-494)
- The redaction of info command values in errors: no parameter of the server carries a secret,
  as each node resolves its object storage credentials itself. (BKRS-494)
- From `pkg/server/segvalidator`: `WithMaxIssues`, the issue lists `ManifestReport.Issues`,
  `ManifestReport.UnrecordedExamples` and `streamers.Stats.ManifestIssues` (its name now holds
  the count), `ValidationReport.Truncated`, `ManifestReport.Truncated`, the types
  `models.ValidationIssue` and `models.ManifestIssue`, and `models.UnknownRecordIndex`. The
  issues are written to the writer of the validator instead. (BKRS-573)
- `streamers.CommitUnreadable` and `streamers.ErrCommitUnreadable`: a commit record the storage
  fails to serve fails the run with `ErrStorage` instead of being described as one a restore
  refuses. (BKRS-573)
- `streamers.Stats.Unrecorded`: nothing read it, and the report counts the segments no
  manifest names in `models.ManifestReport.Unrecorded`. (BKRS-573)

### Fixed

- `pkg/server/segvalidator` reported every segment of a backup written under a path as missing:
  a manifest names its segments from that path down, leaving the path out, and the segments were
  looked for at the root of the storage. The segments a manifest names are now located below the
  path given with `streamers.WithPath`, so they are checked, and segments no manifest names are
  found again. (BKRS-487)
- A batch restore without `IgnoreRecordError` counted the records the server rejected
  (`RECORD_TOO_BIG`, `KEY_MISMATCH`, `BIN_NAME_TOO_LONG`, `ALWAYS_FORBIDDEN`, `FAIL_FORBIDDEN`,
  `BIN_TYPE_ERROR`, `BIN_NOT_FOUND`) as ignored and finished without an error, so the records
  were lost silently. Such a record is now retried under the retry policy and then fails the
  restore, as with batch writes disabled. The error of a failed batch write now matches
  `ErrAerospike`, as the error of a single record write does. With `IgnoreRecordError` set,
  the batch writer now also ignores `KEY_NOT_FOUND_ERROR`, as the single record writer does.
  (BKRS-513)
- `RetryPolicy.Do` no longer runs the operation on a canceled context, and makes up to
  `MaxRetries` retries instead of one fewer. (BKRS-571)
- Continuing a backup from a corrupted state file (`ConfigBackup.Continue`) panicked with
  `assignment to entry in nil map`, or loaded no partition filters, so the backup saved nothing
  and finished without an error. The state is now validated when it is loaded, and the backup
  fails with `ErrCorruptData` if the state has no saved partition filters, a partition range
  outside `[0, 4096)` or an invalid counter. At most 512 MiB of a state file is read.
  (BKRS-524)
- A sampled `pkg/server/segvalidator` run reported the size of the sample as
  `models.ValidationReport.TotalSegments`, so it always equaled `CheckedSegments`. It now
  reports the number of segments the data directories of the streams a restore reads hold,
  counted alongside the check, and `CheckedSegments` stays the size of the sample. A check that
  finishes first waits for the count and logs that it does. A count the storage refuses does
  not fail the run: `TotalSegments` is then `models.UnknownTotalSegments` and a warning is
  logged. (BKRS-573)
- `io/storage/common.RetryableReader` created without a logger panicked when it failed to reopen
  a stream it was retrying. A nil logger now discards what the reader logs, and the reader
  retries the stream as one with a logger does. (BKRS-573)
- `pkg/server/segvalidator` took the `partition_id` of a manifest at its word, and a manifest
  naming its partition as a path, or a segment named `.` or `..`, could make it download an
  object outside the backup from S3. Such a manifest is now reported as unusable: a number has
  to be a partition id, and a string one directory, a quoted number included. So is a manifest
  naming a segment by a path that does not start with the backup id, which made it check a
  segment of another backup, or any object of the storage, in place of one of its own. So is a
  manifest naming a segment no storage holds: a name with a control character, an element
  longer than 255 bytes, or a key longer than 1024 bytes, which was reported as a broken
  segment. So is a manifest naming a segment by a path outside the data directory of its
  stream or, when the manifest names its partition, outside the directory of that partition:
  a restore of the partition would load the records of another one, and the run passed it. A
  `partition_id` written as null is one the manifest does not name. A path given with
  `streamers.WithPath` holding a control character or longer than 1024 bytes fails with
  `ErrInvalidConfig`. (BKRS-573)
- A sampled `streamers.Streamer.StreamSample` run could send fewer segments than asked for
  although the backup held enough: a partition or a stream recording fewer segments than its
  share of the sample left the rest of its share unfilled. For example, a sample of 10 out of a
  partition of 1 segment and one of 50 sent 6. The share a partition or a stream cannot fill is
  now taken from the others, so a sample holds as many segments as asked for, or every segment
  the manifests record when they record fewer. A segment two manifests record takes one place
  of the sample. (BKRS-573)
- A full `pkg/server/segvalidator` run missed a segment no manifest names in a directory where
  a segment the manifests record was missing: the directory held as many segments as recorded,
  so it was not looked at. It is now looked at whenever it holds other segments than the
  manifests record. (BKRS-573)
- A manifest that broke after naming some of its segments left the other segments of its
  directory unchecked and uncounted in a full `pkg/server/segvalidator` run. They are now
  reported in `models.ManifestReport.Unrecorded`, as they are for a manifest that breaks before
  naming any. (BKRS-573)
- `pkg/server/segvalidator` read a manifest value of any size into memory, up to the 256 MiB a
  manifest may take, so a manifest holding one huge string could cost gigabytes over the
  manifests read at once. A manifest holding a value larger than 1 MiB is now reported as
  unusable; the manifest as a whole may still take 256 MiB. (BKRS-573)
- `streamers.NewLocal` followed a symbolic link in the backup that led out of the root
  directory and read what it pointed to. Such a link now fails the run as the storage failing;
  a link that stays in the root, and a root directory that is a link, are followed as before.
  (BKRS-573)
- `pkg/server/segvalidator` trimmed the spaces around the name of a segment a manifest records,
  and so could check another object than the one a restore reads. The name is now used as it
  is recorded. (BKRS-573)
- `pkg/server/segvalidator` failed a full backup of an empty namespace with
  `streamers.ErrNoQueryManifests`, although the server restores it as an empty backup. A
  namespace without query stream manifests is no longer reported when the backup's complete
  commit record names it; it is still listed in `models.ValidationReport.EmptyNamespaces`.
  (BKRS-574)

## [0.13.0] - 2026-11-03

### Added

- Server-integrated backup and restore requests carry every parameter of the server commands.
  `RequestBackup` gains `BinList`; `RequestCommon` gains `Path`, `SetList` and `FilterExp`;
  `RequestRestore` gains `BackupIDs`, a comma-separated list sent as the required `backup-ids`,
  `IncrementalPath`, the settings of both modes `RestoreWorkerThreads`, `RestoreDownloadThreads`,
  `RestoreRPS` and `ExtraTTL`, and the fuzzy restore settings `MaxInflight`,
  `RetryBaseIntervalMs`, `RetryMultiplier`, `RetryMaxAttempts`, `IgnoreRecordError` and
  `ApplyMetadataLast`. `RequestBackup` gains `BackupRPS`, `BackupWorkerThreads`,
  `BackupUploadThreads` and `BackupS3ThroughputTargetGbps`. The new `RequestPrepareRestore`
  carries `HydrateReplica`. An optional field is sent only when it is set: a string when not
  empty, a number when not zero and a pointer when not nil, so the server applies its own default
  otherwise. `RetryBaseIntervalMs` is an `*int`, so that a zero delay can be sent. (BKRS-464)
- `RequestBackup.Policy` and `RequestRestore.Policy` select the policy of a server-integrated
  backup and restore, sent as `backup-policy` and `restore-policy`. The typed `BackupPolicy` is
  `strict`, `best-effort` or `fuzzy`; the typed `RestorePolicy` is `strict`, the cold restore, or
  `fuzzy`, the restore through writes. An empty policy is not sent, so the server applies its
  default. A policy the server does not know fails with `ErrInvalidConfig`, and its error names
  the value. (BKRS-471)
- A restore request that sets a parameter the rest of the request does not accept fails with
  `ErrInvalidConfig` instead of being sent, as the server rejects it: a fuzzy restore setting
  with the strict or the default policy, and `IncrementalPath` with a single backup id. The fuzzy
  policy accepts `FilterExp` and a list of backup ids, as the server does since SERVER-2082.
  (BKRS-464, BKRS-471)
- `ServerBackupInfo.OpenRestore` sends `restore-open`, which releases a namespace held by an
  aborted cold restore. (BKRS-464)
- `ServerBackupInfo.ClearRestoreStorage` sends `restore-clear-storage` to every node whose row of
  a cold restore being prepared reports `clear=required`, so that its SSD namespace storage is
  cleared in place and can reach READY without a node restart. Unlike the other restore commands
  it is sent to each such node, not to the principal; a node that is already clearing or needs no
  clear is skipped, so a retry never clears a node twice, and a failing node does not stop the
  others. `ResponseRestoreState` reports `Clear`, `ClearZeroedBytes` and `ClearMs`; the typed
  `ClearState` is resolved across nodes by `ResolveClearState`, which reports `required` if any
  node requires a clear. (BKRS-464)
- `ResponseBackupState` reports every field of `backup-status`: the effective limits, the byte
  counters, `AbortOrigin` and the upload pipeline diagnostics. (BKRS-464)
- `ResponseRestoreState`, the status of a restore job with every field of `restore-status`, and
  the typed `RestoreState`, `RestoreKind`, `NamespaceState` and `AbortOrigin`. (BKRS-464)
- Info commands are validated before they are sent. A missing required parameter, a nil request,
  a malformed comma-separated `backup-ids` value (empty elements), or a value containing `;` or a
  newline (and `|` for the backup and restore commands) fails with `ErrInvalidConfig`, and a
  server older than 8.1 fails with `ErrUnsupported`. Neither is retried, and the error names only
  the offending keys, never their values. `GetRestoreStatus` validates its namespace the same way,
  although `restore-status` does not send it. (BKRS-464)
- `lister.ErrInvalidBackupID`, of the `ErrInvalidConfig` class, returned by
  `Lister.GetMetadata` for an argument that is not a backup id. (BKRS-474)

### Changed

- `pkg/server/segvalidator` reads segments in the format the server writes now, an ASBK frame
  around the records, and checks each one the way the server does before it restores it: the
  frame header, a body that is not empty, at most 8 MiB and rblock aligned, the record count in
  the frame footer, and every record of the body. A segment without a frame, written by an
  earlier server build, is reported as invalid, and so is an object larger than the 8 MiB plus
  48 bytes the server fetches (`segment.MaxSegmentSize`).
- A record fails its segment when its end marker is not in its last rblock
  (`segment.ErrFrameContentMismatch`), when it is compressed (`segment.ErrCompressedRecord`; it
  used to be skipped), and, in the query stream, when its digest places it in a partition other
  than the one the server restores the segment into (`segment.ErrWrongPartition`). That
  partition is read from the name of the manifest naming the segment, as the server reads it,
  or from the `p<id>` directory of a segment no manifest names. `segment.Validate` takes options
  for it, `segment.WithPartition`, and `streamers.Segment.Partition` reports it.
- A query stream manifest whose name the server cannot parse as
  `{pid}-{regime}-{timestamp}-{uuid}.json` is reported with `streamers.ErrManifestUnusable`, and
  the segments it names are reported as recorded by no manifest: the server skips such a
  manifest on restore.
- The checksum a manifest records for a segment is checked as CRC-32C of the whole segment
  object, which is what the server writes and checks on restore. It used to be checked as IEEE
  CRC-32, and only when the manifest declared `"checksum_algorithm": "crc32"`, so the checksums
  of the backups the server writes now were never checked. The declared algorithm is not read,
  as the server does not read it either.
- A manifest recording a segment without a `size` or a `checksum`, or with either written as
  `null`, is reported with `streamers.ErrManifestUnusable`, as the server aborts the restore on
  such an entry. The recorded size and checksum of every segment a manifest names are now always
  compared: a recorded size of zero and an empty checksum used to skip the comparison.
- A segment that parses but holds a different number of records than its manifest records as
  `record_count` fails with `ErrRecordCountMismatch`, reported against the manifest. A manifest
  that records no count, as a change stream manifest does not, is not compared.
- `ValidationReport.TotalBytes` counts the bytes of the records, the segment frames excluded.
- `ServerBackupInfo.GetRestoreStatus` takes the job id besides the namespace and
  returns the merged `*models.ResponseRestoreState` of all nodes instead of a state string. It
  reads the namespace gate from `ns-state`: the job state is in `state` now, so the namespace
  used to be reported READY while its restore was running. `restore-status` is filtered by the
  job id only, so that a node not hosting the namespace reports its row instead of an error; a
  job of another namespace is not found. (BKRS-464)
- The untyped namespace gate constants `RestoreStateNone`, `RestoreStatePreparing`,
  `RestoreStateReady`, `RestoreStateRestoring`, `RestoreStateFailed` and `NsRestoreStateUnknown`
  are replaced by the typed `NamespaceState` constants, which add `OPENING` and the not hosted
  `-`. The `RestoreState*` names now hold the job states of the `state` field. (BKRS-464)
- `ResolveRestoreState(map[string]struct{}) string` resolved namespace gate states;
  it is now `ResolveRestoreState([]RestoreState) RestoreState` and resolves job states: FAILED,
  then ABORTING, ABORTED and ACTIVE win, COMPLETE only when every node is COMPLETE, UNKNOWN
  otherwise. The namespace gate states are resolved by the new
  `ResolveNamespaceState([]NamespaceState) NamespaceState`, which skips the nodes not hosting the
  namespace and reports READY only when every other node is READY: FAILED wins, then a state it
  does not know, RESTORING, PREPARING, OPENING, NONE and READY last, and no state at all yields an
  empty value. The old function reported READY for a state it did not know and for no state at
  all. (BKRS-464)
- `ResponseBackupState.RecsIncr` and `RecsChange` are renamed to `RecsQueryIncr`
  and `RecsChangeIncr` after the `recs-query-incr` and `recs-change-incr` fields: they used to
  read keys the server no longer reports and were always zero. The job timestamps are parsed in
  the `2026-10-18 01.00.00.123 UTC` layout of the server; they used to be always zero.
  (BKRS-464)
- `ServerBackupInfo.PrepareRestore` takes a `*models.RequestPrepareRestore` instead
  of the job id and namespace. (BKRS-464)
- `RequestRestore.BackupID` is renamed to `BackupIDs` to match the `backup-ids`
  info parameter. (BKRS-464)
- The bool fields of the server-integrated requests are pointers: `NoIndexes` and
  `NoUDFs`, now in `RequestCommon`. A nil value is not sent. `SetList` and `Path` moved to
  `RequestCommon`, so struct literals that set them change. (BKRS-464)
- `RequestRestore.FuzzyRestore` is replaced by `RequestRestore.Policy`:
  `RestorePolicyFuzzy` selects the fuzzy restore, `RestorePolicyStrict` or an empty policy the
  cold one. The fuzzy restore settings are fields of `RequestRestore`. (BKRS-464, BKRS-471)
- `Lister.GetMetadata` takes a backup id and looks it up under the lister's prefix, as
  `FetchAllMetadata` does. Anything that is not a backup id fails with `ErrInvalidBackupID`.
  (BKRS-474)
- **Breaking.** The Secret Agent client now comes from
    `github.com/aerospike/tools-common-go/secretagent`, shared with the other Aerospike Go tools.
    `NewSecretAgentClient` returns `*secretagent.Client` from that package. (TOOLS-4533)
- Secret references are parsed like the Aerospike C tools do: `secrets:<key>` without a resource
  is accepted, and a reference is split on its last colon, so the resource may contain colons.
  (TOOLS-4533)
- `SecretAgentConfig` with a client certificate and no CA file is rejected as `ErrInvalidConfig`.
  The certificate used to be ignored and the connection made in plaintext. (TOOLS-4533)
- `SecretAgentConfig` with an empty `CaFile`, `CertFile` or `KeyFile` is rejected as
  `ErrInvalidConfig`. An empty `CaFile` would otherwise turn TLS off silently. (TOOLS-4533)
- `NewSecretAgentClient` and `ParseSecret` validate `SecretAgentConfig` as backup and restore
  configs do, and reject an invalid one as `ErrInvalidConfig`. A nil `Address` or
  `ConnectionType` used to cause a panic. (TOOLS-4533)
- `SecretAgentConfig.TimeoutMillisecond` bounds each request as a whole, from dial to response,
  instead of each read and write separately. (TOOLS-4533)
- An empty or malformed Secret Agent response is reported as `ErrCorruptData`. An empty secret
  used to be returned as an empty value. (TOOLS-4533)

### Removed

- `ValidationReport.SkippedCompressed` and `segment.Stats.SkippedCompressed`: a compressed
  record now fails its segment.
- `segment.ErrEmptySegment`, `segment.ErrNoRecords` and `segment.ErrBadTailSlack`. An empty or
  cut segment fails with `segment.ErrFrameTruncated`, `segment.ErrBadBodyLength` or
  `segment.ErrTruncatedRecord`; a body is packed tightly, so no tail of any content is accepted.
- `RequestCommon.AccessKey` and `RequestCommon.SecretKey`. The server ignores these
  parameters since SERVER-700. (BKRS-464)
- `RequestBackup.EnableChangeStream`, which the server no longer accepts. (BKRS-464)
- **Breaking.** The `pkg/secretagent` package, including `connection` and `models`. Use
  `github.com/aerospike/tools-common-go/secretagent` instead. (TOOLS-4533)

### Fixed

- Restore progress reached 100% early on compressed backups and then stopped reporting. Progress
  divided the bytes decoded after decryption and decompression by the stored size of the backup
  files, so a backup compressed 5:1 reported 100% about a fifth of the way through, and printed
  nothing for the rest of the restore. Progress now counts the bytes read from storage, which are
  in the same unit as the file sizes. The new `RestoreStats.StorageBytesRead` counter holds them;
  `TotalBytesRead` still counts decoded bytes. (BKRS-459)

## [0.12.0] - 2026-09-28

### Added

- Set indexes are backed up and restored. The ASB format is bumped to 3.3 to carry them, so a
  backup that contains a set index cannot be read by an older release.
  ([#501](https://github.com/aerospike/backup-go/pull/501), BKRS-334)
- Error classes. Every error a caller can act on now carries exactly one of `ErrInvalidConfig`,
  `ErrNotFound`, `ErrStorage`, `ErrCorruptData`, `ErrUnsupported`, `ErrAerospike` and
  `ErrSecretAgent`, so a failure can be handled with `errors.Is` instead of matching message text.
  The classes live in the new leaf package `github.com/aerospike/backup-go/errclass` and are
  re-exported from the root package as `backup.ErrInvalidConfig` and so on. The values are
  identical, so `errors.Is` matches either spelling. Which class an error carries is part of the
  library contract; the message text is not. (BKRS-364)
- Segment validation for server-integrated backups, in the new package `pkg/server/segvalidator`:
  it walks the segments of a backup in local or S3 storage and reports missing, truncated,
  mis-sized and checksum-mismatched ones.
  ([#505](https://github.com/aerospike/backup-go/pull/505), BKRS-344)
- `ClusterInfo.GetClusterStable`, which reports whether the cluster key is the same on every
  node, and a lister for server-integrated backups in `pkg/server/lister` that reads and sorts
  their metadata from S3. ([#470](https://github.com/aerospike/backup-go/pull/470), SERVER-898)
- `models.MetadataStatus` in `pkg/server/lister`, the state a server-integrated backup was left in,
  with the values it can hold: `MetadataStatusComplete` for a backup that ran to the end and
  `MetadataStatusAborted` for one that was stopped before it finished. `Metadata.Status` now has
  this type instead of `string`, so a listing can tell the two apart without matching literals.
  (BKRS-446)
- Fuzzy restore for server-integrated backups: `RequestRestore` accepts `FuzzyRestore` and `Path`.
  ([#483](https://github.com/aerospike/backup-go/pull/483), BKRS-255)
- `ServerBackupInfo.AbortBackup`, which stops a running server-integrated backup job.
  ([#529](https://github.com/aerospike/backup-go/pull/529), BKRS-431)
- `asinfo.IsJobID`, which reports whether a string has the shape of a server-integrated backup
  job id. It lets a storage listing tell backup folders apart from any other prefix.
  ([#530](https://github.com/aerospike/backup-go/pull/530), BKRS-433)
- Exported progress helpers in `pkg/estimates`, so a server-integrated backup can report progress
  the same way a client-side one does: `TargetPrintInterval`, `EstimateWarmup`, `ProgressThreshold`
  and `RemainingTime`. ([#525](https://github.com/aerospike/backup-go/pull/525), BKRS-332)
- `backup.RecordsRecountInterval`, the interval at which a running backup refreshes its record
  count. ([#533](https://github.com/aerospike/backup-go/pull/533), BKRS-434)
- `models.InfoMap.ParseUint32`, alongside the existing `ParseUint64` and `ParseInt64`.
  ([#534](https://github.com/aerospike/backup-go/pull/534), BKRS-440)
- `SecretAgentConfig.MinTLSVersion`, for deployments that still need a TLS version below the new
  1.2 floor. ([#516](https://github.com/aerospike/backup-go/pull/516), BKRS-361)
- Repository documentation and process files: a security policy, a code of conduct, issue and
  pull request templates, a release script and this changelog.
  ([#518](https://github.com/aerospike/backup-go/pull/518), BKRS-363)

### Changed

- **Breaking.** The Secret Agent client moved from `pkg/secret-agent` to `pkg/secretagent`.
  ([#519](https://github.com/aerospike/backup-go/pull/519), BKRS-365)
- **Breaking.** Generic type parameters were removed from the encoding and pipeline types.
  `EncoderType`, `EncoderTypeASB` and `models.TokenConstraint` are gone, and `Encoder`, `Decoder`
  and the pipeline types are no longer generic. `ConfigRestore.EncoderType` no longer selects an
  encoder: ASB is the only format.
  ([#512](https://github.com/aerospike/backup-go/pull/512), BKRS-360)
- **Breaking.** `Client.Backup` returns the `BackupHandler` interface instead of `*BackupHandler`,
  and the restore handler interface was renamed from `Restorer` to `RestoreHandler`. Both make the
  handlers straightforward to fake in a caller's tests.
  ([#503](https://github.com/aerospike/backup-go/pull/503))
- **Breaking.** `InfoGetter` was split into `ClusterInfo` and `ServerBackupInfo`, which it now
  composes, so a caller can depend on the half it uses.
  ([#484](https://github.com/aerospike/backup-go/pull/484))
- **Breaking.** `asb.NewEncoderConfig` takes a `models.SIndexInfo` instead of a single
  `hasExpressionSIndex` flag. ([#501](https://github.com/aerospike/backup-go/pull/501), BKRS-334)
- **Breaking.** `Encoder.EncodeToken` appends to a caller-owned `[]byte` and returns it, instead of
  writing into a `*bytes.Buffer`: `EncodeToken(token *models.Token, dst []byte) ([]byte, error)`.
  A caller reuses the backing slice across records. The record encoder behind it was rewritten
  around a flat append chain with single-pass escaping and a namespace/set line cache, which
  encodes a metadata-heavy record about twice as fast with no allocation on the hot path.
  ([#498](https://github.com/aerospike/backup-go/pull/498))
- **Breaking.** The `ServerBackupInfo` methods dropped the `Server` infix, to match the rest of the
  interface: `StartServerBackup`, `StartServerRestore` and `PrepareServerRestore` are now
  `StartBackup`, `StartRestore` and `PrepareRestore`.
  ([#529](https://github.com/aerospike/backup-go/pull/529), BKRS-431)
- **Breaking.** `infomodels.ResponseBackupState` was reshaped to carry everything the
  `backup-status` info command reports. `RecsScan` is gone, split into `RecsBase` and `RecsIncr`,
  and the counters are now `uint64` and `uint32` rather than `int`. New fields: `RecsFiltered`,
  `RecsDegenerate`, `RecsSkippedXDRTomb`, `RecsReadFailed`, `PartitionsCountPending`,
  `DrainBlockedMigrations`, `CountReadFailures` and `ErrorReason`. The response is read by key
  rather than by position, because the server omits the optional fields, and the new job states
  `COMMITTING`, `ABORTING` and `ABORTED` are recognised.
  ([#534](https://github.com/aerospike/backup-go/pull/534), BKRS-440)
- **Breaking.** The job id of a server-integrated backup is no longer a Citrusleaf timestamp but a
  UTC timestamp with a random base36 salt, shaped as `260316T142035-k3f9`, so that two jobs started
  in the same second cannot collide. The backup lister recognises only this shape, so it no longer
  lists snapshots written by an earlier release.
  ([#530](https://github.com/aerospike/backup-go/pull/530), BKRS-433)
- Info commands that look the cluster principal up before sending their own command no longer retry
  the two separately. The nested retries multiplied the number of attempts and the total backoff.
  ([#533](https://github.com/aerospike/backup-go/pull/533), BKRS-434)
- `Client.Estimate` rejects a config with `StateFile` set, because an estimate never reads or writes
  backup state. ([#520](https://github.com/aerospike/backup-go/pull/520), BKRS-386)
- Error messages are now prefixed with the class they belong to, for example
  `storage error: failed to open root /backups: permission denied`. Code that matches on message
  text should move to `errors.Is`. (BKRS-364)
- `Client.Backup` now rejects a nil writer, and a nil reader when it is asked to continue from a
  state file; `Client.Restore` now rejects a nil streaming reader. All three fail immediately with
  `ErrInvalidConfig` instead of failing later and less clearly. (BKRS-364)
- Server-integrated backup and restore commands are sent only to principal nodes.
  ([#485](https://github.com/aerospike/backup-go/pull/485), BKRS-258)
- Server-integrated backup state processing was reworked and its response models moved to
  `pkg/asinfo/models`; the metadata struct of the backup lister was trimmed to what the server
  actually reports. ([#490](https://github.com/aerospike/backup-go/pull/490),
  [#492](https://github.com/aerospike/backup-go/pull/492), BKRS-323, BKRS-325)
- The backup file limit is validated through a `NoChunkLimit` capability on the storage options
  rather than a check for the local backend, so the root package no longer imports a concrete
  storage implementation. Behaviour is unchanged except for stdout, which no longer reports a
  misleading chunk size error for a non-zero file limit.
  ([#513](https://github.com/aerospike/backup-go/pull/513), BKRS-359)
- The test suite is split into hermetic unit tests and Docker-backed integration tests behind the
  `integration` build tag, with CI, linting and `make test-unit` aligned with that split. An
  integration test covering a backup and restore of every Aerospike data type was added. Go is
  now 1.25.13 and the Aerospike client v8.8.0.
  ([#517](https://github.com/aerospike/backup-go/pull/517),
  [#482](https://github.com/aerospike/backup-go/pull/482),
  [#522](https://github.com/aerospike/backup-go/pull/522), BKRS-362, BKRS-387)
- Uber's NilAway runs in CI over the production code, and is available locally as `make nilaway`.
  ([#520](https://github.com/aerospike/backup-go/pull/520), BKRS-386)
- CI workflows also run for the `dev` branch, and the pinned GitHub actions were updated.
  ([#486](https://github.com/aerospike/backup-go/pull/486),
  [#474](https://github.com/aerospike/backup-go/pull/474),
  [#478](https://github.com/aerospike/backup-go/pull/478),
  [#480](https://github.com/aerospike/backup-go/pull/480),
  [#481](https://github.com/aerospike/backup-go/pull/481))
- Package documentation and the README were rewritten, including the supported import paths.
  ([#515](https://github.com/aerospike/backup-go/pull/515),
  [#518](https://github.com/aerospike/backup-go/pull/518), BKRS-357, BKRS-363)
- The asinfo client was reorganised into `client.go`, `client_cluster.go` and `client_backup.go`,
  and its duplicated request and retry paths were folded into a few helpers. The change is
  internal: no exported behaviour depends on it.
  ([#538](https://github.com/aerospike/backup-go/pull/538), BKRS-445)

### Fixed

- A failed job that was cancelled at the same moment reported `context canceled` instead of the
  error that actually caused it, because both were ready and the wait picked one at random. The
  job error now wins. Failing to remove the state file no longer turns a finished backup into a
  failed one either. ([#514](https://github.com/aerospike/backup-go/pull/514), BKRS-358)
- Backup state is flushed and its files closed before the handler shuts down, so a continuation
  can no longer read a half-written state file and fail with `EOF`.
  ([#489](https://github.com/aerospike/backup-go/pull/489), BKRS-324)
- A `RetryPolicy` with a `BaseTimeout` of zero, which asks for immediate retries, panicked on the
  first backoff: the jitter was drawn from a non-positive range.
  ([#533](https://github.com/aerospike/backup-go/pull/533), BKRS-434)
- A record whose ASB token did not fit the 1 MB decoder buffer failed to restore. Tokens now span
  several buffer fills, so records of at least 8 MB decode correctly.
  ([#520](https://github.com/aerospike/backup-go/pull/520), BKRS-386)
- The estimate printer goroutine outlived the job it reported on, ticking until the context was
  cancelled, because the `break` meant to end it only left the enclosing `select`.
  ([#525](https://github.com/aerospike/backup-go/pull/525), BKRS-332)
- Server-integrated backup and restore status was requested from inactive nodes, which failed the
  whole status call. Only live nodes are asked now, and the same applies to the node list sent with
  a restore preparation. ([#523](https://github.com/aerospike/backup-go/pull/523), BKRS-332)
- The backup lister built the metadata object key by concatenating strings, so a prefix with a
  trailing slash produced a key the bucket did not hold. The key is now assembled with `path.Join`.
  ([#526](https://github.com/aerospike/backup-go/pull/526), BKRS-395)
- The server-integrated backup command passed the set filter under the wrong parameter name,
  `set=` instead of `set-list=`, so the server did not apply it.
  ([#527](https://github.com/aerospike/backup-go/pull/527), BKRS-422)
- Segment validation reported `ErrNoSegments` for a backup of a namespace that held no records.
  Such a backup is valid: it has manifests recording nothing, and it is now validated and reported
  instead of refused. A stream whose data was lost but whose manifests survived is read from the
  manifests too. ([#527](https://github.com/aerospike/backup-go/pull/527), BKRS-422)
- A server-integrated backup or restore was reported as failed when its start command timed out
  after the server had already accepted the job. `StartBackup` and `StartRestore` now look the job
  state up before giving up and report success if the server holds one. The backup is looked up by
  the job id they generate and the restore is matched by job id within the namespace, so state left
  by an earlier job of the same namespace is not taken for the current one. Whether the job then
  succeeds or fails is still reported by `GetBackupStatus` and `GetRestoreStatus`.
  ([#538](https://github.com/aerospike/backup-go/pull/538), BKRS-445)
- `GetSIndexes`, `GetSIndexInfo` and `GetUDFs` reported `%!w(<nil>)` in place of the Aerospike
  error when no cluster node was available, because a client error that wraps nothing was unwrapped
  before being formatted. ([#538](https://github.com/aerospike/backup-go/pull/538), BKRS-445)

### Removed

- **Breaking.** XDR backup support. `Client.BackupXDR`, `ConfigBackupXDR`, `HandlerBackupXDR`,
  the `XDRInfo` interface and the `io/aerospike/xdr` and `io/encoding/asbx` packages are gone,
  along with the ASBX format. ([#495](https://github.com/aerospike/backup-go/pull/495), BKRS-326)
- **Breaking.** `asinfo.Stats`, an exported struct that nothing in the library filled or returned.
  ([#538](https://github.com/aerospike/backup-go/pull/538), BKRS-445)

### Security

- Local and cloud storage path handling was hardened: directory operations go through
  `os.Root`-scoped access, stat-then-act patterns were replaced to close TOCTOU windows,
  directories and files are created with `0700` and `0600`, and file names and object keys are
  validated against `..` segments, leading slashes and NUL bytes before anything touches storage.
  ([#488](https://github.com/aerospike/backup-go/pull/488), BKRS-271)
- Values of sensitive info command parameters (`access-key`, `secret-key`) are redacted from
  errors raised by the asinfo client, and the Secret Agent TLS configuration now defaults to a
  TLS 1.2 floor instead of accepting any version.
  ([#516](https://github.com/aerospike/backup-go/pull/516), BKRS-361)

## [0.11.1] - 2026-08-19

### Fixed

- A secondary index of a type the library does not recognise no longer fails the whole
  namespace backup. Such indexes are logged and skipped instead. This affects set indexes,
  introduced in Aerospike Database 8.1.2, which remain unsupported for backup.
  ([#502](https://github.com/aerospike/backup-go/pull/502), BKRS-334)

## [0.11.0] - 2026-07-15

### Added

- Scan throttling, to cap the load a backup puts on the cluster.
  ([#406](https://github.com/aerospike/backup-go/pull/406), BKRS-8)
- A retry policy for the secondary index and UDF creation commands issued during a restore,
  so a transient cluster error no longer aborts the restore.
  ([#414](https://github.com/aerospike/backup-go/pull/414), BKRS-145)
- Validation of the backup file limit, which now rejects invalid values instead of
  accepting them. ([#448](https://github.com/aerospike/backup-go/pull/448), BKRS-187)

### Changed

- Backup token encoding allocates less memory.
  ([#431](https://github.com/aerospike/backup-go/pull/431))
- Backups to S3 use less memory.
  ([#428](https://github.com/aerospike/backup-go/pull/428), BKRS-155)
- The restore decoder is faster.
  ([#442](https://github.com/aerospike/backup-go/pull/442), BKRS-182)
- Progress is reported with two decimal places and more often, so a long job no longer
  looks stalled. ([#466](https://github.com/aerospike/backup-go/pull/466), BKRS-218)
- Estimate printing moved into a shared component, and a restore now prints the file count
  before it starts. ([#452](https://github.com/aerospike/backup-go/pull/452),
  [#454](https://github.com/aerospike/backup-go/pull/454), BKRS-190)
- Clearer error text for encryption configuration problems.
  ([#440](https://github.com/aerospike/backup-go/pull/440), BKRS-129)
- Internal cleanup of the storage readers, with no change in behaviour.
  ([#437](https://github.com/aerospike/backup-go/pull/437), BKRS-178)

### Fixed

- A cancelled backup released its limiter slots, so later backups could not start.
  ([#409](https://github.com/aerospike/backup-go/pull/409), BKRS-114)
- Retries of large resumable uploads to Google Cloud Storage were effectively disabled,
  because the backoff outlasted the per-chunk retry deadline. Transient 429 and 503
  responses during highly parallel backups are now retried.
  ([#476](https://github.com/aerospike/backup-go/pull/476), BKRS-244)
- Record count errors are logged at WARN rather than ERROR, as they are not fatal.
  ([#429](https://github.com/aerospike/backup-go/pull/429), BKRS-156)
- The internal client ID no longer appears in log messages.
  ([#418](https://github.com/aerospike/backup-go/pull/418), BKRS-148)

## [0.10.1] - 2026-08-27

Backport of the 0.11.1 fix onto the 0.10 line. Released after 0.11.1.

### Fixed

- Unrecognised secondary index types are logged and skipped instead of failing the backup.
  ([#502](https://github.com/aerospike/backup-go/pull/502), BKRS-334)

## [0.10.0] - 2026-03-10

### Changed

- Faster escaping in the encoder.
  ([#374](https://github.com/aerospike/backup-go/pull/374), FMWK-893)
- Redundant context passing removed.
  ([#375](https://github.com/aerospike/backup-go/pull/375), FMWK-894)
- Faster integer parsing in the decoder.
  ([#379](https://github.com/aerospike/backup-go/pull/379), FMWK-881)
- Debug logs are quieter. ([#400](https://github.com/aerospike/backup-go/pull/400), BKRS-87)
- The scan limiter reports more about its state.
  ([#403](https://github.com/aerospike/backup-go/pull/403))
- Error and log message wording normalised across the library.
  ([#405](https://github.com/aerospike/backup-go/pull/405))
- The save command checks the context.
  ([#386](https://github.com/aerospike/backup-go/pull/386), FMWK-915)

### Fixed

- Size calculation for nested directories.
  ([#383](https://github.com/aerospike/backup-go/pull/383), FMWK-909)
- Aerospike client updated to pick up a drop index fix.
  ([#408](https://github.com/aerospike/backup-go/pull/408), BKRS-26)

## [0.9.0] - 2026-01-12

### Added

- A counter of retry attempts for write operations.
  ([#356](https://github.com/aerospike/backup-go/pull/356), FMWK-849)
- A configurable buffer size for the local reader.
  ([#359](https://github.com/aerospike/backup-go/pull/359), FMWK-860)
- Metadata is carried inside a single-file backup.
  ([#362](https://github.com/aerospike/backup-go/pull/362), APPS-1971)
- The node list is retried inside the version info command.
  ([#363](https://github.com/aerospike/backup-go/pull/363), FMWK-864)
- Full TLS support in the secret agent configuration.
  ([#368](https://github.com/aerospike/backup-go/pull/368), APPS-1991)
- Base64-encoded keys are accepted.
  ([#369](https://github.com/aerospike/backup-go/pull/369), APPS-2007)
- Single-line PEM files are accepted.
  ([#370](https://github.com/aerospike/backup-go/pull/370), APPS-2008)

### Changed

- Aerospike client updated to v8.4.2.
  ([#360](https://github.com/aerospike/backup-go/pull/360))
- S3 operations optimised.
  ([#344](https://github.com/aerospike/backup-go/pull/344), FMWK-816)
- Azure Blob Storage IO optimised.
  ([#353](https://github.com/aerospike/backup-go/pull/353), FMWK-836)
- Writer initialisation refactored.
  ([#358](https://github.com/aerospike/backup-go/pull/358), FMWK-856)

### Fixed

- The records-per-second limiter.
  ([#354](https://github.com/aerospike/backup-go/pull/354), FMWK-851)
- The in-doubt counter for batch writes.
  ([#355](https://github.com/aerospike/backup-go/pull/355), FMWK-850)
- A goroutine leaked when a backup completed successfully.
  ([#371](https://github.com/aerospike/backup-go/pull/371), FMWK-882)
- Checksum validation on Google Cloud Storage.
  ([#372](https://github.com/aerospike/backup-go/pull/372), APPS-2010)
- Estimate calculation for a set that does not exist.
  ([#373](https://github.com/aerospike/backup-go/pull/373), APPS-2011)

## [0.8.0] - 2025-11-05

### Added

- Metadata is written to dedicated backup files.
  ([#338](https://github.com/aerospike/backup-go/pull/338), FMWK-799)
- Expression-based secondary indexes are backed up.
  ([#335](https://github.com/aerospike/backup-go/pull/335), FMWK-797)
- Retryable readers for Azure Blob Storage and Google Cloud Storage.
  ([#340](https://github.com/aerospike/backup-go/pull/340),
  [#341](https://github.com/aerospike/backup-go/pull/341), FMWK-818, FMWK-819)
- Total path size calculation can be turned off.
  ([#347](https://github.com/aerospike/backup-go/pull/347), FMWK-843)
- Validation rejecting duplicated elements in configs.
  ([#349](https://github.com/aerospike/backup-go/pull/349), FMWK-847)

### Changed

- The retry policy was reworked.
  ([#342](https://github.com/aerospike/backup-go/pull/342), FMWK-817)
- Availability-zone aware backups optimised.
  ([#334](https://github.com/aerospike/backup-go/pull/334), FMWK-813)
- Better error handling and messages, including errors from the ZSTD library and the case
  of missing rack nodes. ([#343](https://github.com/aerospike/backup-go/pull/343),
  [#346](https://github.com/aerospike/backup-go/pull/346),
  [#351](https://github.com/aerospike/backup-go/pull/351),
  [#352](https://github.com/aerospike/backup-go/pull/352))

### Fixed

- Record calculation for a rack list.
  ([#348](https://github.com/aerospike/backup-go/pull/348), FMWK-846)
- Backup size estimation refined.
  ([#339](https://github.com/aerospike/backup-go/pull/339))

## [0.7.0] - 2025-09-17

### Added

- Backup and restore through standard input and output.
  ([#332](https://github.com/aerospike/backup-go/pull/332), APPS-1891)
- A retryable S3 reader.
  ([#336](https://github.com/aerospike/backup-go/pull/336), APPS-1912)

### Fixed

- The skip counter was not incremented when restoring with the no-records flag.
  ([#333](https://github.com/aerospike/backup-go/pull/333), FMWK-811)

## [0.6.0] - 2025-08-20

### Removed

- **Breaking.** The backup CLI tools no longer ship from this repository. They live in
  [aerospike-backup-cli](https://github.com/aerospike/aerospike-backup-cli).
  ([#320](https://github.com/aerospike/backup-go/pull/320), APPS-1804)

### Added

- Versioning of asinfo commands.
  ([#324](https://github.com/aerospike/backup-go/pull/324), FMWK-795)
- An exported getter for the info client.
  ([#327](https://github.com/aerospike/backup-go/pull/327), FMWK-805)

### Changed

- The reader was reworked for sequential processing.
  ([#331](https://github.com/aerospike/backup-go/pull/331), FMWK-807)
- Expression secondary indexes are ignored.
  ([#321](https://github.com/aerospike/backup-go/pull/321), FMWK-798)
- The bandwidth limiter and the scan limiting mechanism were improved.
  ([#315](https://github.com/aerospike/backup-go/pull/315),
  [#330](https://github.com/aerospike/backup-go/pull/330), FMWK-788, FMWK-806)
- The file writer closing mechanism was reworked.
  ([#322](https://github.com/aerospike/backup-go/pull/322), APPS-1820)
- Stricter partition filter validation, and clearer text for invalid token and info command
  errors. ([#317](https://github.com/aerospike/backup-go/pull/317),
  [#323](https://github.com/aerospike/backup-go/pull/323),
  [#326](https://github.com/aerospike/backup-go/pull/326))

### Fixed

- A race when metrics were read from a closed pipeline.
  ([#325](https://github.com/aerospike/backup-go/pull/325), APPS-1849)

### Security

- GitHub workflows run with minimal permissions.
  ([#318](https://github.com/aerospike/backup-go/pull/318))

## [0.5.1] - 2025-07-08

### Changed

- The context error check was removed from IO operations.
  ([#313](https://github.com/aerospike/backup-go/pull/313), APPS-1798)

## [0.5.0] - 2025-07-07

### Added

- A retry policy for the cloud storage providers.
  ([#290](https://github.com/aerospike/backup-go/pull/290), FMWK-745)
- Backup file validation.
  ([#296](https://github.com/aerospike/backup-go/pull/296), FMWK-763)
- Docker images for the CLI tools.
  ([#297](https://github.com/aerospike/backup-go/pull/297), FMWK-773)
- Validation of the backup continuation flags.
  ([#298](https://github.com/aerospike/backup-go/pull/298), FMWK-774)
- Validation of prefer-racks.
  ([#306](https://github.com/aerospike/backup-go/pull/306), FMWK-787)

### Changed

- The processing pipeline architecture was simplified.
  ([#292](https://github.com/aerospike/backup-go/pull/292), FMWK-737)
- The ASB decoder is faster.
  ([#293](https://github.com/aerospike/backup-go/pull/293), FMWK-758)
- Errors from a batch write retry are joined and de-duplicated.
  ([#289](https://github.com/aerospike/backup-go/pull/289))
- Mockery updated to v3.
  ([#288](https://github.com/aerospike/backup-go/pull/288), FMWK-752)

### Fixed

- A memory leak during restore.
  ([#309](https://github.com/aerospike/backup-go/pull/309), APPS-1794)
- A race in the pipeline metrics.
  ([#301](https://github.com/aerospike/backup-go/pull/301), FMWK-778)
- The reader chain did not stop when the context was cancelled.
  ([#304](https://github.com/aerospike/backup-go/pull/304), APPS-1765)
- A limiter burst error, and bandwidth limiter overhead.
  ([#305](https://github.com/aerospike/backup-go/pull/305),
  [#308](https://github.com/aerospike/backup-go/pull/308), APPS-1779, APPS-1788)
- Rack-list backup against Aerospike Database 6.
  ([#291](https://github.com/aerospike/backup-go/pull/291), FMWK-759)
- The state file is removed once a backup finishes.
  ([#294](https://github.com/aerospike/backup-go/pull/294), FMWK-702)
- Empty files are skipped on restore.
  ([#295](https://github.com/aerospike/backup-go/pull/295), FMWK-766)
- Estimate calculation when restoring from a directory list.
  ([#299](https://github.com/aerospike/backup-go/pull/299), APPS-1748)
- Integer type conversion in the decoder.
  ([#310](https://github.com/aerospike/backup-go/pull/310))

### Removed

- Total Records was dropped from the report, and context processing improved.
  ([#300](https://github.com/aerospike/backup-go/pull/300), APPS-1716)

## [0.4.0] - 2025-05-15

### Added

- Access key authentication for AWS.
  ([#199](https://github.com/aerospike/backup-go/pull/199), FMWK-642)
- Rack-aware backups.
  ([#263](https://github.com/aerospike/backup-go/pull/263), FMWK-722)
- Restore from archived files.
  ([#240](https://github.com/aerospike/backup-go/pull/240), FMWK-683)
- Object storage class configuration.
  ([#234](https://github.com/aerospike/backup-go/pull/234), APPS-1503)
- A configurable chunk size for the writers.
  ([#273](https://github.com/aerospike/backup-go/pull/273), FMWK-742)
- An in-doubt counter.
  ([#258](https://github.com/aerospike/backup-go/pull/258), APPS-1552)
- Records-per-second and kilobytes-per-second metrics for the reader and the writer.
  ([#265](https://github.com/aerospike/backup-go/pull/265),
  [#267](https://github.com/aerospike/backup-go/pull/267), FMWK-728, FMWK-730)
- MAX_RETRIES_EXCEEDED counts as retriable.
  ([#285](https://github.com/aerospike/backup-go/pull/285), APPS-1574)

### Changed

- Aerospike client updated to v8.
  ([#228](https://github.com/aerospike/backup-go/pull/228))
- Base64 encoding is faster, using segmentio/asm/base64.
  ([#266](https://github.com/aerospike/backup-go/pull/266),
  [#268](https://github.com/aerospike/backup-go/pull/268), FMWK-731, FMWK-735)
- Encoding formatting functions optimised, and record number estimation made cheaper.
  ([#271](https://github.com/aerospike/backup-go/pull/271),
  [#275](https://github.com/aerospike/backup-go/pull/275), FMWK-741, FMWK-732)
- The storage IO package structure was reorganised.
  ([#229](https://github.com/aerospike/backup-go/pull/229), FMWK-677)
- Node list filtering reworked and the command structure reorganised.
  ([#279](https://github.com/aerospike/backup-go/pull/279), FMWK-727)
- Linting moved to golangci-lint v2.
  ([#260](https://github.com/aerospike/backup-go/pull/260), FMWK-707)

### Fixed

- The total records counter in the metrics.
  ([#274](https://github.com/aerospike/backup-go/pull/274), FMWK-741)
- The records-per-second limiter in parallel mode.
  ([#280](https://github.com/aerospike/backup-go/pull/280), FMWK-743)
- Parallelism when filtering by node list.
  ([#283](https://github.com/aerospike/backup-go/pull/283), APPS-1688)
- Reported file size for compressed and encrypted files.
  ([#244](https://github.com/aerospike/backup-go/pull/244), FMWK-690)
- PKCS1 key parsing.
  ([#245](https://github.com/aerospike/backup-go/pull/245), FMWK-692)
- The record count at namespace level.
  ([#247](https://github.com/aerospike/backup-go/pull/247), APPS-1547)

## [0.3.1] - 2024-12-24

### Fixed

- ASB encoding of float values.
  ([#189](https://github.com/aerospike/backup-go/pull/189), APPS-1385)

## [0.3.0] - 2024-12-02

### Added

- Restore accepts a list of directories.
  ([#188](https://github.com/aerospike/backup-go/pull/188), FMWK-620)

### Changed

- Files and folders are created lazily by the common writer.
  ([#184](https://github.com/aerospike/backup-go/pull/184),
  [#186](https://github.com/aerospike/backup-go/pull/186), FMWK-612, FMWK-619)

### Fixed

- User keys are restored.
  ([#185](https://github.com/aerospike/backup-go/pull/185), FMWK-613)
- Backup of restored records that carry no user key.
  ([#187](https://github.com/aerospike/backup-go/pull/187))

## [0.2.0] - 2024-11-21

First beta of the `asbackup` and `asrestore` tools written in Go, released from this
repository alongside the library.

### Added

- Google Cloud Storage and Azure Blob Storage backends.
  ([#120](https://github.com/aerospike/backup-go/pull/120),
  [#135](https://github.com/aerospike/backup-go/pull/135), FMWK-538, FMWK-542)
- Single-file backup.
  ([#123](https://github.com/aerospike/backup-go/pull/123), FMWK-393)
- Backup state and continuation, so an interrupted job can be resumed.
  ([#158](https://github.com/aerospike/backup-go/pull/158), FMWK-570)
- Per-node backup parallelism, and node-list, partition-list and after-digest filtering.
  ([#145](https://github.com/aerospike/backup-go/pull/145),
  [#149](https://github.com/aerospike/backup-go/pull/149),
  [#153](https://github.com/aerospike/backup-go/pull/153),
  [#130](https://github.com/aerospike/backup-go/pull/130))
- The estimate operation.
  ([#154](https://github.com/aerospike/backup-go/pull/154), FMWK-568)
- Options for extra TTL, ignoring permanent errors, removing artifacts, compact, no-TTL-only
  and prefer-racks. ([#127](https://github.com/aerospike/backup-go/pull/127),
  [#128](https://github.com/aerospike/backup-go/pull/128),
  [#146](https://github.com/aerospike/backup-go/pull/146),
  [#148](https://github.com/aerospike/backup-go/pull/148),
  [#151](https://github.com/aerospike/backup-go/pull/151),
  [#152](https://github.com/aerospike/backup-go/pull/152))
- A read-after parameter for the cloud readers.
  ([#155](https://github.com/aerospike/backup-go/pull/155), FMWK-559)
- Secret agent support for the cloud configuration.
  ([#161](https://github.com/aerospike/backup-go/pull/161), FMWK-519)
- Client and batch policy timeouts are exposed.
  ([#177](https://github.com/aerospike/backup-go/pull/177),
  [#181](https://github.com/aerospike/backup-go/pull/181), FMWK-610, FMWK-611)

### Changed

- IO operations were pulled out of the configuration structs.
  ([#121](https://github.com/aerospike/backup-go/pull/121), FMWK-529)
- The restore process was refactored, and the handler's context revised.
  ([#122](https://github.com/aerospike/backup-go/pull/122),
  [#137](https://github.com/aerospike/backup-go/pull/137), FMWK-531)
- Go 1.22 is required.
  ([#178](https://github.com/aerospike/backup-go/pull/178), FMWK-592)

### Fixed

- Restore failed when records were skipped.
  ([#168](https://github.com/aerospike/backup-go/pull/168), APPS-1327)
- Records with no bins are skipped on restore.
  ([#159](https://github.com/aerospike/backup-go/pull/159), APPS-1309)
- The modified-before, modified-after and after-digest filters.
  ([#160](https://github.com/aerospike/backup-go/pull/160),
  [#163](https://github.com/aerospike/backup-go/pull/163), APPS-1314, APPS-1312)
- The filter expression in the record reader.
  ([#180](https://github.com/aerospike/backup-go/pull/180), APPS-1346)
- A nil check before releasing the semaphore in the record reader.
  ([#129](https://github.com/aerospike/backup-go/pull/129))
- S3 directory checking, backup listing markers, and errors while streaming files from a
  directory. ([#166](https://github.com/aerospike/backup-go/pull/166),
  [#170](https://github.com/aerospike/backup-go/pull/170),
  [#174](https://github.com/aerospike/backup-go/pull/174),
  [#176](https://github.com/aerospike/backup-go/pull/176))
- The Google Cloud Storage reader stops iterating on any error.
  ([#138](https://github.com/aerospike/backup-go/pull/138))
- Missing restore configuration mappings.
  ([#157](https://github.com/aerospike/backup-go/pull/157), APPS-1304)
- Parsing of an info command result containing a secret.
  ([#164](https://github.com/aerospike/backup-go/pull/164), FMWK-584)

## [0.1.0] - 2024-08-21

Initial release.

[Unreleased]: https://github.com/aerospike/backup-go/compare/v0.13.0...HEAD
[0.13.0]: https://github.com/aerospike/backup-go/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/aerospike/backup-go/compare/v0.11.1...v0.12.0
[0.11.1]: https://github.com/aerospike/backup-go/compare/v0.11.0...v0.11.1
[0.11.0]: https://github.com/aerospike/backup-go/compare/v0.10.0...v0.11.0
[0.10.1]: https://github.com/aerospike/backup-go/compare/v0.10.0...v0.10.1
[0.10.0]: https://github.com/aerospike/backup-go/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/aerospike/backup-go/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/aerospike/backup-go/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/aerospike/backup-go/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/aerospike/backup-go/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/aerospike/backup-go/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/aerospike/backup-go/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/aerospike/backup-go/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/aerospike/backup-go/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/aerospike/backup-go/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/aerospike/backup-go/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/aerospike/backup-go/releases/tag/v0.1.0
