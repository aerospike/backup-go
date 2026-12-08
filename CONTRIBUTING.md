# Contributing

## Requirements

- Go 1.25.13+ (the language version and toolchain are in [go.mod](go.mod); CI reads them from there)
- Docker, only for the integration tests
- [Mockery](https://github.com/vektra/mockery), pinned in [tools.go](tools.go) / [go.mod](go.mod)
  and installed by `make mockery-install`

## Make targets

| Target | What it does |
| --- | --- |
| `make test-unit` | Unit tests only. No Aerospike, no object storage, no Docker |
| `make test-race` | The same tests under the race detector; CI runs this on every PR |
| `make integration-up` | Start Aerospike, MinIO, Azurite, and fake-gcs in Docker |
| `make integration-down` | Stop and remove those containers |
| `make integration-status` | Show whether each service is running |
| `make test-integration` | Unit **and** integration tests. Needs `make integration-up` |
| `make test-e2e` | End-to-end tests in [tests/e2e](tests/e2e/README.md). They start their own Aerospike; Docker running is enough |
| `make test` | Verbose alias for the unit tests |
| `make coverage` | Unit + integration tests with a coverage profile; this is what CI uploads |
| `make fmt` | Applies the formatters from `.golangci.yaml` |
| `make lint` | Runs golangci-lint |
| `make nilaway` | Runs [NilAway](https://github.com/uber-go/nilaway) on production packages (no tests, no mocks) |
| `make vet` | Runs `go vet ./...` |
| `make tidy` | Runs `go mod tidy`; CI fails a PR that leaves `go.mod`/`go.sum` untidy |
| `make vuln` | Runs govulncheck; CI requires it to pass |
| `make build-examples` | Compiles everything under `./examples/...` |
| `make mockery-install` | Installs the pinned mockery version |
| `make mocks-generate` | Regenerates all mocks from `.mockery.yaml` |
| `make mocks-clean` | Deletes every `mocks` directory |

## Tests

Tests that need Aerospike or object storage are behind the `integration` build tag, so a
fresh clone with no Docker running passes:

```bash
make test-unit
```

`make test-integration` adds the tagged tests and needs the services below. New tests that
talk to a real service belong in a `*_integration_test.go` file starting with:

```go
//go:build integration
```

The AWS tests write their MinIO profile into the test's own `t.TempDir()` and point the SDK
at it, so nothing ever touches `~/.aws/credentials`.

Start the services (same images and setup as
[.github/workflows/tests.yml](.github/workflows/tests.yml)):

```bash
make integration-up
make test-integration
```

When you are done:

```bash
make integration-down
```

The script lives at [scripts/integration-services.sh](scripts/integration-services.sh).
Container names are prefixed with `backup-go-` so they do not clash with other local stacks.
MinIO stands in for S3; the script creates the `backup` and `asbackup` buckets the tests need.

### End-to-end tests

[tests/e2e](tests/e2e/README.md) runs the library against an Aerospike node it starts itself
with [testcontainers-go](https://golang.testcontainers.org/), on a port Docker picks, and
checks the backup files it writes. It needs Docker running but none of the services above:

```bash
make test-e2e
```

`make test-e2e E2E_SHARDS=8` splits it over 8 processes run at once. It carries the same
`integration` tag, so `make test-integration` and `make coverage` run it too. See [tests/e2e/README.md](tests/e2e/README.md) for its layout and how to add a test.

### Community Edition vs Enterprise Edition

The Aerospike image is **Enterprise Edition**. It runs under the
[Aerospike evaluation licence](https://aerospike.com/legal/eval-license/), which allows
development and testing use on a single node.

Enterprise is required, not a preference: the integration suite exercises features that
Community Edition does not have — among them rack awareness, the `racks:` info command and
rack-filtered backups, and server-side backup and restore jobs. Those tests fail against a CE
node, so no CE image is offered here. Anything you can check without those features is
already covered by `make test-unit`, which needs no server at all.

## Mocks

Mocks are generated, committed, and checked in CI: the `mocks-check` workflow regenerates
them and fails on any diff. After changing an interface:

```bash
make mocks-generate
```

Then commit the result together with the interface change.

## Linting

CI runs golangci-lint v2.14.0 against [.golangci.yaml](.golangci.yaml). The repo also has a
pre-commit hook for it, plus gitleaks, end-of-file and trailing-whitespace fixers:

```bash
pre-commit install
```

A local golangci-lint older than v2 will reject the config with "unknown linters" — match the
CI version.

## License headers

Every `.go` file starts with the Apache 2.0 header, test files and `tests/` included; the
`license-checker` workflow enforces it. Copy the header from any existing file into new ones.

## Pull requests

Target the `dev` branch. `main` holds releases. Every CI gate must be green: unit tests under
the race detector, integration tests, lint, NilAway, license headers, up-to-date mocks, a tidy
`go.mod`/`go.sum`, compiling examples, and the vulnerability scans (Snyk fails on High and
Critical; govulncheck must report nothing).
