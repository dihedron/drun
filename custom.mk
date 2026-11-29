# Add custom targets below...

#
# compile is the default target; it builds the
# application for the default platform (linux/amd64)
#
.DEFAULT_GOAL := compile

# GOLANGCI_LINT_VERSION is the golangci-lint the lint target expects: the one
# the golangci-lint workflow runs
GOLANGCI_LINT_VERSION := 2.14

.PHONY: lint
lint: ## check that the code is clean (gofmt, go vet, golangci-lint); every build runs it first
	@echo "Checking the code..."
	@unformatted="$$(gofmt -l cmd internal pkg test)"; \
		if [ -n "$$unformatted" ]; then echo "not formatted with gofmt (run gofmt -w):" >&2; echo "$$unformatted" >&2; exit 1; fi
	@go vet ./...
	@command -v golangci-lint >/dev/null 2>&1 || { echo "golangci-lint is not installed: go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v$(GOLANGCI_LINT_VERSION).0" >&2; exit 1; }
	@golangci-lint version 2>/dev/null | grep -q "version $(GOLANGCI_LINT_VERSION)\." || echo "warning: golangci-lint is not v$(GOLANGCI_LINT_VERSION), which CI runs: its findings may differ" >&2
	@golangci-lint run ./...

.PHONY: compile
compile: lint go-dev ## build for the default linux/amd64 platform

.PHONY: snapshot
snapshot: signing-check lint go-snapshot ## build a snapshot version for the supported platforms (signed if GPG_FINGERPRINT and GPG_KEY_FILE are set)

.PHONY: release
release: signing-check lint ## build a release version (requires a valid tag and the packaging key), documents included
	@test -n "$(GPG_FINGERPRINT)" || { echo "a release must be signed: set GPG_FINGERPRINT and GPG_KEY_FILE" >&2; exit 1; }
	@# GORELEASER_CURRENT_TAG is the tag being released, which also names the
	@# packages; git describe picks any of several tags on the commit
	@DOCS_VERSION="$${GORELEASER_CURRENT_TAG:-$$(git describe --tags --exact-match)}" docs/build.sh
	@$(MAKE) --no-print-directory go-release

.PHONY: docs
docs: ## build the release documents (PDF) into build/docs/ (needs docker or podman)
	@docs/build.sh

# signing-check: the packaging key (T-11) signs the checksums file through gpg
# (GPG_FINGERPRINT) and the packages through nfpm (GPG_KEY_FILE, its armored
# private key): both or neither, so that no build is half signed
.PHONY: signing-check
signing-check:
	@if [ -n "$(GPG_FINGERPRINT)" ] && [ ! -r "$(GPG_KEY_FILE)" ]; then echo "GPG_FINGERPRINT is set but GPG_KEY_FILE is not a readable key file" >&2; exit 1; fi
	@if [ -z "$(GPG_FINGERPRINT)" ] && [ -n "$(GPG_KEY_FILE)" ]; then echo "GPG_KEY_FILE is set but GPG_FINGERPRINT is not" >&2; exit 1; fi

.PHONY: clean
clean: ## clean the binary directory
	@rm -rf dist

# FUZZTIME is how long make fuzz runs each fuzz target
FUZZTIME ?= 30s

.PHONY: fuzz
fuzz: ## run every fuzz target for FUZZTIME each (default 30s); go test runs their seeds anyway
	@for pkg in $$(go list ./...); do \
		for target in $$(go test -list '^Fuzz' "$$pkg" | grep '^Fuzz'); do \
			echo "$$pkg $$target"; \
			go test "$$pkg" -run '^$$' -fuzz "^$$target$$" -fuzztime $(FUZZTIME) || exit 1; \
		done; \
	done

# CONTAINER runs the secret scanners; podman works as well
CONTAINER ?= docker

# the scanners run at their latest release; CI pins its versions
# (.github/workflows/ci.yml), and "make scanners" shows when they fall behind:
# versions that differ disagree on findings
GITLEAKS_IMAGE := zricethezav/gitleaks:latest
TRUFFLEHOG_IMAGE := ghcr.io/trufflesecurity/trufflehog:latest

.PHONY: scanners
scanners: ## pull the latest secret scanners and compare their versions with CI's pins (run before every commit)
	@$(CONTAINER) pull -q $(GITLEAKS_IMAGE) >/dev/null
	@$(CONTAINER) pull -q $(TRUFFLEHOG_IMAGE) >/dev/null
	@echo "gitleaks:   latest $$($(CONTAINER) run --rm $(GITLEAKS_IMAGE) version | tr -d v), CI $$(sed -n 's/.*GITLEAKS_VERSION: *//p' .github/workflows/ci.yml)"
	@echo "TruffleHog: latest $$($(CONTAINER) run --rm $(TRUFFLEHOG_IMAGE) --version 2>&1 | awk '{print $$2}'), CI $$(sed -n 's/.*trufflehog@.*# *v//p' .github/workflows/ci.yml)"

.PHONY: secrets
secrets: scanners ## scan the history and the working tree for secrets with gitleaks and TruffleHog, as CI does (run before every commit)
	@echo "gitleaks: history..."
	@$(CONTAINER) run --rm -v "$(CURDIR)":/repo:ro $(GITLEAKS_IMAGE) git /repo --config /repo/.gitleaks.toml --no-banner --redact
	@echo "gitleaks: working tree..."
	@$(CONTAINER) run --rm -v "$(CURDIR)":/repo:ro $(GITLEAKS_IMAGE) dir /repo --config /repo/.gitleaks.toml --no-banner --redact
	@echo "TruffleHog: history..."
	@$(CONTAINER) run --rm -v "$(CURDIR)":/repo:ro $(TRUFFLEHOG_IMAGE) git file:///repo --results=verified,unknown --fail --no-update
	@echo "TruffleHog: working tree..."
	@$(CONTAINER) run --rm -v "$(CURDIR)":/repo:ro $(TRUFFLEHOG_IMAGE) filesystem /repo --exclude-paths=/repo/.trufflehog-exclude --results=verified,unknown --fail --no-update

# govulncheck runs through "go run" so that it is always built with the
# current toolchain (a binary built with an older Go cannot read newer sources);
# "-scan module" flags every vulnerable module in go.mod, called or not, as
# CI's dependency review does (-C: module scans fail in a directory without
# Go files, such as the root)
.PHONY: vuln
vuln: ## check go.mod and the code for known vulnerabilities with govulncheck (run before every commit)
	@# both always run: a finding in one must not hide the other
	@rc=0; \
	go run golang.org/x/vuln/cmd/govulncheck@latest -C cmd/drun -scan module || rc=1; \
	go run golang.org/x/vuln/cmd/govulncheck@latest ./... || rc=1; \
	exit $$rc

# SPIKE_REPEAT is how many times make spike repeats the randomised spike tests
SPIKE_REPEAT ?= 100

.PHONY: spike
spike: ## re-check the external assumptions (EXT-nn, EXT-S-nn) in depth: run on every bump of raft, go-plugin or go-sqlite3
	@go test -race -count=1 -v ./test/spike/... -args -spike.repeat=$(SPIKE_REPEAT)
	@go test -count=1 -run '^$$' -bench . -benchtime 3s ./test/spike/...

.PHONY: proto
proto: ## regenerate the Go code of the protobuf definitions in proto/ (needs protoc and protoc-gen-go)
	@protoc --go_out=. --go_opt=module=github.com/dihedron/drun \
		--go-grpc_out=. --go-grpc_opt=module=github.com/dihedron/drun \
		$$(find proto -name '*.proto')

# STRESS_DURATION and SOAK_DURATION are how long the stress tests run, in
# parallel: the supervisor under random faults (with the audit's A-2 and
# A-4 conditions) and members replaced at their own addresses over the real
# transport (A-1, drun-audit-fixes.md); a soak takes hours: run it overnight
# (AGENTS.md rules 14, 15)
STRESS_DURATION ?= 2m
SOAK_DURATION ?= 8h

.PHONY: stress
stress: ## run the stress tests (in-process clusters under random faults, members replaced at their addresses) for STRESS_DURATION (default 2m), with the race detector
	@DRUN_STRESS=$(STRESS_DURATION) go test -race -count=1 -v -run '^TestStress' -timeout 0 ./internal/supervisor/ ./internal/raftnode/

.PHONY: soak
soak: ## the same for SOAK_DURATION (default 8h): an overnight run
	@DRUN_STRESS=$(SOAK_DURATION) go test -count=1 -v -run '^TestStress' -timeout 0 ./internal/supervisor/ ./internal/raftnode/

.PHONY: bench-logstore
bench-logstore: ## compare the Raft log stores (bolt, wal): append latency, cluster commits, disk after compaction (FW-2)
	@go test -run '^$$' -bench 'LogStoreAppend|ClusterApply' -benchtime 3s ./internal/raftnode/
	@go test -run '^$$' -bench 'LogStoreDisk' -benchtime 1x ./internal/raftnode/

.PHONY: package-check
package-check: ## check the packages in dist/ (after make snapshot): static binaries, paths, owners, modes
	@test/packaging/check.sh

# POSTGRES_IMAGE is the PostgreSQL of make test-postgres, pinned
POSTGRES_IMAGE := docker.io/library/postgres:18.6-alpine@sha256:9ba53c7d41ea093baf5c1ba635ba5434c4f979880527d49bb7d9237d3193085b

.PHONY: test-postgres
test-postgres: ## run the fence helper's and the fenced-counter's PostgreSQL tests against a throwaway PostgreSQL container
	@name=drun-test-postgres-$$$$; \
	$(CONTAINER) run -d --rm --name $$name -e POSTGRES_PASSWORD=test -e POSTGRES_DB=test -p 127.0.0.1::5432 $(POSTGRES_IMAGE) >/dev/null || exit 1; \
	trap '$(CONTAINER) stop '$$name' >/dev/null' EXIT; \
	port=$$($(CONTAINER) port $$name 5432/tcp | head -1 | sed 's/.*://'); \
	for i in $$(seq 1 60); do $(CONTAINER) exec $$name pg_isready -U postgres -d test -h 127.0.0.1 >/dev/null 2>&1 && break; sleep 1; done; \
	DRUN_TEST_POSTGRES="postgres://postgres:test@127.0.0.1:$$port/test?sslmode=disable" \
		go test -race -count=1 -v -run 'TestConformance|TestFencing|TestCheckerFindsViolations' ./cmd/drun-runnable-fenced-counter/ \
		&& DRUN_TEST_POSTGRES="postgres://postgres:test@127.0.0.1:$$port/test?sslmode=disable" go test -race -count=1 -v ./pkg/runnable/fence/...

