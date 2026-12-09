# E2E test findings

What the e2e tests and their review turned up that is **not being fixed now**. The tests cover
what works; everything here is fixed or documented later.

Status: `open` until someone decides `fix` or `document`.

Reviewed at `5805a86`, 2026-12-08, by reading. Rows marked *run* were corrected from runs against
the local asd build. T1, T2, T3, T6, T7 and T10 were closed by stronger tests; each of T1, T2, T3
and T6 was seen failing once against a staged broken condition.

## Library

| ID | Finding | Evidence | Status |
|----|---------|----------|--------|
| L1 | `FAILED` is treated as an end state, but the server moves a `FAILED` job on to `ABORTED` or `COMPLETE`. `ResolveBackupState` and `ResolveRestoreState` return it once every node is terminal; `isBackupStateTerminal`, `isRestoreStateTerminal` and `ResponseRestoreState.IsFinished` count it as finished | `pkg/asinfo/models/response_backup_state.go:336-384`, `restore_state.go:150-188`, `response_restore_state.go:434-438` | open |
| L2 | The `RestoreStateFailed` doc says the failed node keeps `FAILED`. The server reports `ABORTED` once the cluster-wide abort arrives | `pkg/asinfo/models/restore_state.go:26-29` | open |
| L3 | A start the server refuses is retried 4 times, about 7 s, under the default retry policy | SB-22, `TestStartRefusals` | open |
| L4 | `parseInfoFields` drops parse errors and missing keys, so a status field the server stops sending reads as zero | `pkg/asinfo/models/job_status.go:153-159` | open |
| L5 | The `BackupPolicyBestEffort` doc says best-effort falls back to fuzzy after a failure. It does not say that a filter expression reading the clock (TTL, time since update) always commits it fuzzy from the base scan, which SB-28 shows | `pkg/asinfo/models/requests.go:24-27`, SB-28 | open |
| L6 | A restore with `Namespace` mapping maps the records only. `NewChangeNamespace` rewrites record keys and passes every other token through, so the backup's secondary indexes are created in the source namespace, not the destination. *Run:* after a restore mapping `test` to `e2eOther`, `sindex-list` shows the index in `test` and none in `e2eOther`. ABS's namespace mapping inherits this. SR-6 skips its index check with a pointer here | `internal/processors/change_namespace.go:46`, SR-6 | open |
| L7 | The library treats FAILED as terminal, but on the server it is not: FAILED means one node failed, the principal then aborts the job on every node, and the job ends ABORTED, or still COMPLETE when it can commit anyway (a best-effort backup, or one whose commit was already decided). `isBackupStateTerminal` and `isRestoreStateTerminal` include FAILED; `ResolveBackupState` and `ResolveRestoreState` return FAILED once every node is in COMPLETE, FAILED or ABORTED, and ABORTING while a node with FAILED is next to one still running; `RestoreStateFailed`'s doc says the failed node keeps it. So `GetBackupStatus` and `GetRestoreStatus` report FAILED on one node, a state the package calls final, while the job still runs: a caller that stops there gets no finish time and no `AbortOrigin`, and misses the real end. *Run (SB-33, 5 of 5 each):* on one node a backup to a missing bucket or with rejected keys goes INIT, FAILED, ABORTED, and a cold restore of corrupt segments ACTIVE, FAILED, ABORTED; the node logs `STATE INIT -> FAILED` then `STATE FAILED -> ABORTED`. Staged with FAILED as an end state, SB-11 stops at FAILED with an empty `AbortOrigin`. *Not researched yet:* what a node next to a failed one reports on several nodes, whether the failed node keeps FAILED there, and a FAILED job that ends COMPLETE; none of these has been run. The unit tests pin the current resolution ("failed once every node is terminal"), so a fix changes them. To fix once researched | `pkg/asinfo/models/response_backup_state.go:344-384`, `pkg/asinfo/models/restore_state.go:26-29,156-188`; SB-33 | open: research, then fix |

## Server behaviour ABS reports

| ID | Finding | Evidence | Status |
|----|---------|----------|--------|
| S1 | A fuzzy restore of a strict chain counts each tombstone copy in `Deletes`: 20 for the 10 durable deletes of SB-32's incremental backup, which holds one copy per round that read it. The strict restore of the same chain counts 10. ABS reports `Deletes`, so a fuzzy chain restore over-reports deletes by up to the number of rounds | SB-15 (10), SB-32 (*run:* 20); SB-32 asserts 10 ≤ `Deletes` ≤ 20 | open |
| S2 | A fuzzy server restore can report `COMPLETE` without recreating a secondary index the backup holds, while it does recreate the UDF. SB-9 "with" failed in 4 of 6 full 8-shard runs: 3 of 5 read the index once at `COMPLETE`, and 1 more polled `sindex-list` for 180 s and the index never came. The restore status showed nothing unusual (Total = Applied = 20, no error). Before the restore the test drops the index, waits until `sindex-list` no longer shows it, restores the backup without the index, and drops it once more (already gone). *Probe:* SB-9 alone passed 12 of 12, four at a time and then eight at a time, four of those eight waiting 10 s after the drop. So it was not reproduced outside the full run, and whether it needs a recent drop of the index or also hits an index the node never had is unknown. Not SERVER-2448, which is the index count missing from the status. *Server build:* a local asd that reports `Aerospike Enterprise Edition build 8.1.1.0-167-g5ac1c62fb`: commit `5ac1c62fb09a9564ad6e298e1fb47d04e17963d8` of the `backup-restore2` branch, built for Linux aarch64 on 2026-12-03 (sha256 of the binary starts `210fb5d6921faafc`), run with `--preview backup-restore` in `aerospike-builder:latest`. The index check of SB-9 "with" is skipped with a pointer here; its records and UDF are still checked | SB-9, `TestBackupNoIndexesNoUDFs`; repeated runs below | open |
| S3 | A backup status can read `ABORTED` before its `AbortOrigin` is set. *Run:* once, in a full 8-shard run on 2026-12-09, SB-11 "wrong profile" polled every 5 ms (SB-33) and its first `ABORTED` read had an empty `AbortOrigin`; the next run, and 5 runs of SB-11 alone, did not show it. The node's raw status was not captured that time; SB-11 now logs it when it happens, and reads the origin once the job has its finish time. A caller that reads the origin at the first `ABORTED` may get none. Not reproduced, so not yet a server ticket | SB-11, SB-33 | open: capture the raw status |

## Tests that pass without proving the guarantee

| ID | Guarantee | Finding |
|----|-----------|---------|
| T4 | SB-11 | "`FAILED` comes first" cannot be asserted: *run:* a probe read `FAILED` at 0.3 s and `ABORTED`/server later, so it happens, but it lasts less than a poll. The test and its row now say it "may" come first |
| T5 | SB-22 | A job ID returned with `ErrOutcomeUnknown` has no real-node test; only the unit tests in `pkg/asinfo` cover it. (The `errors.As` clause is gone from the row: a server answer is not an `*as.AerospikeError`, and the row now names `asinfo.ResultCode`) |
| T8 | SB-3  | Three fields, not "every non-zero setting" |
| T9 | SB-9  | `NoIndexes` and `NoUDFs` are tested only together |
| T11 | README | The literal-values list names `BackupState` `FAILED`, `RestoreState` `FAILED`/`ABORTING` and `NamespaceState` `PREPARING`; no test observes them |

## Repeated runs

The whole package, five times in a row at 8 shards (`make test-e2e E2E_SHARDS=8`), against the
local asd build, 2026-12-08: on `61258fd` (135 to 137 s a run); on `bc42a73` after the step 4
changes (134 to 138 s); on `b878887` with SR-1 to SR-12 (131 to 141 s); and on `7f05137` after the second audit (137 to
142 s). SR-2's case "replace with the generation check" came after `b878887`, and passed 5 of 5 on
its own before it was in a full run on `7f05137`. Every run used the asd build named in S2.

| Test | Failed on `61258fd` | Failed on `bc42a73` | Failed on `b878887` | Failed on `7f05137` | Cause | Now |
|------|--------|--------|--------|--------|-------|-----|
| `TestServerBackup/TestBackupNoIndexesNoUDFs/with` (SB-9) | 3 of 5 | skipped | index check skipped | index check skipped | the restore completed without the index (S2); the next full run polled 180 s and it never came | index check skipped, pointing at S2 |
| every other test | 0 of 5 | 0 of 5 | 0 of 5 | 0 of 5 | | |

CI repeats the runs with the `runs` input of the `E2E tests` workflow (`workflow_dispatch`).

## Not run in CI

| ID | Finding |
|----|---------|
| C1 | The `E2E tests` workflow runs the server suites with `BACKUP_GO_E2E_REQUIRE_SERVER=1`, so they fail instead of skipping. *Run* on `61258fd`: the JFrog login works on a push and the image search reaches `docker pull`, which fails with "invalid reference format" because the registry is empty. Two things are missing, both for a repository admin: the repository variable `JF_ARTIFACTORY_REGISTRY_URL` (ABS uses `aerospike.jfrog.io`) and the secret `FEATURES_CONF`. Until both are set the job fails on every push; that is intended. `make coverage` still skips the server suites |
| C2 | `make coverage` gives each package 10 minutes. *Run:* the e2e package takes about 9 min serial on the local asd (server suite 455 s, two-node suite 57 s, scan suite 13 s), over the budget for a package once the server suite runs there. `make test-e2e E2E_SHARDS=8` takes 2 min 18 s; it needs its own CI job |
| C3 | Two strict backups are avoidable: SB-2 can read SB-14's backup, and SB-20 can use SB-4's request |

## Delegated by ABS

ABS does not test these and relies on backup-go. "Unit" means a test without a node.

| Behaviour | Covered by |
|-----------|-------|
| Restore policies: unique, replace, no-generation | SR-1, SR-2, SR-3, both writers |
| Extra TTL on a scan restore | SR-4 (SB-18 covers the server restore) |
| Set filter at restore | SR-5 |
| Namespace mapping at restore | SR-6, records only: the index is not mapped (L6) |
| Restore failing on a wrong or missing encryption key | SR-7 |
| AES256; compression other than ZSTD | SR-7 / only ZSTD exists (SR-8) |
| Compact | SR-9 |
| Bandwidth limit | SR-12, lower bound |
| `ConfigBackup.RecordsPerSecond` | SR-11, lower bound |
| Socket and total timeouts | none: they need fault injection |
| Node list | one node, so "works", not "restricts": it needs two or more nodes |
| UDFs and indexes after a scan restore | SR-10: queried and run |
| Deeply nested records | depth 3 |

Covered against a real node: data types and big records, file limit, partition list, set list
and bin list on backup, bin filter at restore, batch writes, restore tps, AES128, ZSTD, the
modified-before window.

## Deferred

- `HeldReason` = `truncate-state-live` (SB-23, moved to SB-26) has no test. On one node a truncate
  is refused while a restore is active and a strict restore is refused at start once truncate
  state exists, so it cannot be reached. On two nodes no way was tried to give a non-principal
  node truncate state the principal does not see.
- Possible flake, seen once: an exploratory two-node run read the combined backup status at
  `COMPLETE` with `ProgressPct` 97.5. Four later runs read 100 on every node and combined. SB-26
  does not check `ProgressPct`; SB-27 checks it on one node only.
- `go.mod` gains testcontainers-go, its aerospike module and `moby/moby/api` in the root module.
  Consumers do not compile them, but they enter the module graph and the Snyk scan.
- The branch has no pull request: 32 files, 3807 lines. A split: `go.mod` and the scan suite; the
  `pkg/asinfo` comments and `cmd_unset_test.go`; the server suite.
- Possible flakes, unconfirmed: SB-8 compares the host and node clocks in whole seconds; the scan
  suite does not wait for its truncate.
- README still says "planned" and "will"; `doc.go:49` says every image is pulled.
