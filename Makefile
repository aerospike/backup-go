SHELL = bash
WORKSPACE = $(shell pwd)
GO ?= $(shell which go || echo "/usr/local/go/bin/go")
NPROC := $(shell nproc 2>/dev/null || getconf _NPROCESSORS_ONLN)

# Build tag guarding the tests that need Aerospike or object storage.
INTEGRATION_TAG = integration

GO_TEST_FLAGS = -parallel $(NPROC) -timeout=10m -count=1

GOVULNCHECK_VERSION = v1.7.0
# go.uber.org/nilaway has no tagged releases; pin the module pseudo-version.
NILAWAY_VERSION = v0.0.0-20260808063849-8649a03c818a

INTEGRATION_SERVICES = scripts/integration-services.sh

.PHONY: fmt
fmt:
	golangci-lint fmt --build-tags=$(INTEGRATION_TAG)

.PHONY: lint
lint:
	golangci-lint run --build-tags=$(INTEGRATION_TAG)

# Production packages only: skip tests and generated mocks.
.PHONY: nilaway
nilaway:
	$(GO) run go.uber.org/nilaway/cmd/nilaway@$(NILAWAY_VERSION) \
		-test=false \
		-exclude-test-files \
		$$($(GO) list ./... | grep -v '/mocks')

.PHONY: vet
vet:
	$(GO) vet ./...

.PHONY: tidy
tidy:
	$(GO) mod tidy

# Unit tests only: no Aerospike, no object storage, no Docker.
.PHONY: test-unit
test-unit:
	$(GO) test $(GO_TEST_FLAGS) ./...

# Unit tests under the race detector. This is what CI runs on every PR.
.PHONY: test-race
test-race:
	$(GO) test -race $(GO_TEST_FLAGS) ./...

# Unit + integration tests. Run `make integration-up` first (see CONTRIBUTING.md).
.PHONY: test-integration
test-integration:
	$(GO) test -tags=$(INTEGRATION_TAG) $(GO_TEST_FLAGS) ./...

# End-to-end tests only. They start their own Aerospike in Docker, so they need
# Docker running but not `make integration-up` (see tests/e2e/README.md).
# E2E_SHARDS splits the e2e tests over that many processes run at once, each with its
# own containers; see tests/e2e/shard.go. E2E_TIMEOUT bounds one process. A shard's
# output goes to $(E2E_DIR)/shard-<n>.log.
E2E_SHARDS ?= 1
E2E_TIMEOUT ?= 30m
E2E_DIR = $(CURDIR)/build/e2e

.PHONY: test-e2e
test-e2e:
ifeq ($(E2E_SHARDS),1)
	$(GO) test -tags=$(INTEGRATION_TAG) -count=1 -v -timeout=$(E2E_TIMEOUT) ./tests/e2e/...
else
	mkdir -p $(E2E_DIR)
	$(GO) test -c -tags=$(INTEGRATION_TAG) -o $(E2E_DIR)/e2e.test ./tests/e2e
	cd tests/e2e && seq $(E2E_SHARDS) | xargs -P $(E2E_SHARDS) -n 1 sh -c '\
		log=$(E2E_DIR)/shard-$$1.log; \
		BACKUP_GO_E2E_SHARD=$$1/$(E2E_SHARDS) $(E2E_DIR)/e2e.test \
			-test.v -test.count=1 -test.timeout=$(E2E_TIMEOUT) > $$log 2>&1 \
		&& echo "shard $$1: ok" \
		|| { grep -e "--- FAIL" $$log; echo "shard $$1: FAILED, see $$log"; exit 1; }' sh
endif

.PHONY: integration-up integration-down integration-status integration-restart
integration-up:
	$(INTEGRATION_SERVICES) up

integration-down:
	$(INTEGRATION_SERVICES) down

integration-status:
	$(INTEGRATION_SERVICES) status

integration-restart:
	$(INTEGRATION_SERVICES) restart

# Kept as the default entry point: hermetic, same as test-unit.
.PHONY: test
test:
	$(GO) test $(GO_TEST_FLAGS) -v ./...

.PHONY: vuln
vuln:
	$(GO) run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...

.PHONY: build-examples
build-examples:
	$(GO) build -o /dev/null ./examples/...

.PHONY: coverage
coverage:
	$(GO) test -tags=$(INTEGRATION_TAG) $(GO_TEST_FLAGS) ./... -coverprofile to_filter.cov -coverpkg ./...
	grep -v "test\|mocks" to_filter.cov > coverage.cov
	rm -f to_filter.cov
	$(GO) tool cover -func coverage.cov

# Install mockery for generating test mocks. The version is pinned in go.mod
# through tools.go, so this always matches what CI checks against.
.PHONY: mockery-install
mockery-install:
	$(GO) install github.com/vektra/mockery/v3

# Iterate over project directory and generate mocks in packages where they must be.
# FYI: --recursively not working, because then mockery creates mock in root dirs, not putting them to /mocks folder.
.PHONY: mocks-generate
mocks-generate: mockery-install
	@echo "Generating mocks with config..."
	mockery --config=.mockery.yaml

# Removing all mocks in the project.
.PHONY: mocks-clean
mocks-clean:
	@echo "Cleaning up all 'mocks' directories..."
	@find . -type d -name 'mocks' -exec rm -rf {} +
