# E2E test findings

What the e2e tests and their review turned up that is **not being fixed now**. The tests cover
what works; everything here is fixed or documented later.

Status: `open` until someone decides `fix` or `document`.

Reviewed at `5805a86`, 2026-12-08, by reading. Rows marked *run* were corrected from runs against
the local asd build.

## Library

| ID | Finding | Evidence | Status |
|----|---------|----------|--------|
| L1 | `FAILED` is treated as an end state, but the server moves a `FAILED` job on to `ABORTED` or `COMPLETE`. `ResolveBackupState` and `ResolveRestoreState` return it once every node is terminal; `isBackupStateTerminal`, `isRestoreStateTerminal` and `ResponseRestoreState.IsFinished` count it as finished | `pkg/asinfo/models/response_backup_state.go:336-384`, `restore_state.go:150-188`, `response_restore_state.go:434-438` | open |
| L2 | The `RestoreStateFailed` doc says the failed node keeps `FAILED`. The server reports `ABORTED` once the cluster-wide abort arrives | `pkg/asinfo/models/restore_state.go:26-29` | open |
| L3 | A start the server refuses is retried 4 times, about 7 s, under the default retry policy | SB-22, `TestStartRefusals` | open |
| L4 | `parseInfoFields` drops parse errors and missing keys, so a status field the server stops sending reads as zero | `pkg/asinfo/models/job_status.go:153-159` | open |
| L5 | The `BackupPolicyBestEffort` doc says best-effort falls back to fuzzy after a failure. It does not say that a filter expression reading the clock (TTL, time since update) always commits it fuzzy from the base scan, which SB-28 shows | `pkg/asinfo/models/requests.go:24-27`, SB-28 | open |

## Tests that pass without proving the guarantee

| ID | Guarantee | Finding |
|----|-----------|---------|
| T1 | SB-27 | `RecsPerSec` and `BytesOutPerSec` are never read. "Parse on every sample" cannot fail (L4). The monotonic checks pass if progress sits at 0 and jumps to 100 |
| T2 | SB-20 | "Stays gated" checks only `NsState != NONE`; no write is tried before `OpenRestore`, so the test passes if the namespace was never closed |
| T3 | SB-24 | 200 records at 50 rps is about 4 s. The first job is checked as running only before the second start, so the overlap is not asserted. *Run:* the second backup takes under 1 s and the first ends after it, in 2 of 2 runs, but no assertion checks the first was still running when the second ended |
| T4 | SB-11 | "`FAILED` comes first" is not asserted; only the final state is checked. *Run:* a probe read `FAILED` at 0.3 s and `ABORTED`/server later, so it happens, but a test reading it would race the abort |
| T5 | SB-22 | A job ID returned with `ErrOutcomeUnknown` has no real-node test; only the unit tests in `pkg/asinfo` cover it. (The `errors.As` clause is gone from the row: a server answer is not an `*as.AerospikeError`, and the row now names `asinfo.ResultCode`) |
| T6 | SB-10 | `> 0` objects under `config/`; the negative is a 5 s window |
| T7 | SB-4  | The end-to-end request sets `Path`, `Bucket`, `Region`, `Profile` and `Endpoint`, so it is not "every optional field unset". No restore request end to end |
| T8 | SB-3  | Three fields, not "every non-zero setting" |
| T9 | SB-9  | `NoIndexes` and `NoUDFs` are tested only together |
| T10 | Restore helpers | `serverJobEnded` stops at `FAILED`, so `endRunningJobs` does not abort a failed job before the next test (`serverbuild.go:241`). `restore()` fails the test at `FAILED` (`serverrestore.go:52`): right for a restore expected to complete, since a failed restore only goes on to `ABORTED`, but it reports the node's first answer rather than the final one. The two polls in `TestAbortRestoreThenOpen` (`server_restore_test.go:275,282`) would fail if an operator abort passed through `FAILED`; *run:* not seen in 3 runs. Backup polling is right |
| T11 | README | The literal-values list names `BackupState` `FAILED`, `RestoreState` `FAILED`/`ABORTING` and `NamespaceState` `PREPARING`; no test observes them |

## Not run in CI

| ID | Finding |
|----|---------|
| C1 | The `E2E tests` workflow runs the server suites with `BACKUP_GO_E2E_REQUIRE_SERVER=1`, so they fail instead of skipping, but it cannot pull the server image until a repository admin sets up JFrog OIDC for this repository and the `FEATURES_CONF` secret (see the workflow's header). Until then the job fails at the JFrog step. `make coverage` still skips them |
| C2 | `make coverage` gives each package 10 minutes. *Run:* the e2e package takes about 9 min serial on the local asd (server suite 455 s, two-node suite 57 s, scan suite 13 s), over the budget for a package once the server suite runs there. `make test-e2e E2E_SHARDS=8` takes 2 min 18 s; it needs its own CI job |
| C3 | Two strict backups are avoidable: SB-2 can read SB-14's backup, and SB-20 can use SB-4's request |

## Delegated by ABS, with no real-node test here

ABS does not test these and relies on backup-go. "Unit" means a test without a node.

| Behaviour | Today |
|-----------|-------|
| Restore policies: unique, replace, no-generation | none |
| Extra TTL on a scan restore | none (SB-18 covers the server restore) |
| Set filter at restore | unit |
| Namespace mapping at restore | unit; the integration test maps `test` to `test` |
| Restore failing on a wrong or missing encryption key | none |
| AES256; compression other than ZSTD | unit / only ZSTD exists |
| Compact | unit |
| Bandwidth limit | unit; no rate assertion against a node |
| `ConfigBackup.RecordsPerSecond` | none; the integration test sets `ScanPolicy.RecordsPerSecond` |
| Socket and total timeouts | none |
| Node list | one node, so "works", not "restricts" |
| UDFs after a scan restore | count only |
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
