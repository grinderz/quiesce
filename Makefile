MAKEFLAGS += --warn-undefined-variables

.ONESHELL:
.SHELLFLAGS := -o errtrace -o pipefail -o noclobber -o errexit -o nounset -c
SHELL := bash
.DEFAULT_GOAL := help

GO_GOLANGCI_LINT_VERSION ?= 2.16.0
GO_GOLANGCI_LINT_TIMEOUT ?= 10m
GO_GOTESTSUM_VERSION ?= 1.13.0
PRE_COMMIT_VERSION ?= 4.7

GO_GOLANGCI_LINT_CMD ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v$(GO_GOLANGCI_LINT_VERSION)
GO_GOTESTSUM_ARGS ?= --format testname
GO_GOTESTSUM_CMD ?= go run gotest.tools/gotestsum@v$(GO_GOTESTSUM_VERSION) $(GO_GOTESTSUM_ARGS) --
GO_TEST_CMD ?= $(GO_GOTESTSUM_CMD)
PRE_COMMIT ?= uvx pre-commit@$(PRE_COMMIT_VERSION)
GO_MOD_ID := github.com/grinderz/quiesce
GO_LINE_LENGTH ?= 120

GO_TEST_COVERAGE_EXCLUDE ?= (_mock\.go|/testmocks/|\.pb\.go)
GO_TEST_COVERAGE_THRESHOLD ?= 0
GO_TEST_REPEAT_COUNT ?= 2
GO_TEST_SHUFFLE ?= on
# Go accepts only the last -tags flag. Combine user tags and the coverage tag.
GO_TEST_TAGS ?=
go-empty :=
go-space := $(go-empty) $(go-empty)
go-comma := ,
GO_TEST_TAGS_FLAG = $(if $(strip $(GO_TEST_TAGS)),-tags=$(subst $(go-space),$(go-comma),$(strip $(subst $(go-comma),$(go-space),$(GO_TEST_TAGS)))))

GO_DOCKER_GO_VERSION ?= $(shell awk '/^go / {print $$2}' go.mod)
GO_DOCKER_DEBIAN_VERSION ?= trixie
GO_DOCKER_IMAGE ?= golang:$(GO_DOCKER_GO_VERSION)-$(GO_DOCKER_DEBIAN_VERSION)
GO_DOCKER_MOD_CACHE_VOLUME ?= quiesce-go-mod-cache
GO_DOCKER_BUILD_CACHE_VOLUME ?= quiesce-go-build-cache

ARTIFACTS_DIR ?= artifacts
BIN ?= $(ARTIFACTS_DIR)/quiesce
RELEASE_DIR := $(ARTIFACTS_DIR)/release
INTEGRATION_BIN ?=
ARGS ?=

##@ General

.PHONY: help
help: ## Display this help screen
	@awk 'BEGIN {FS = ":.*## "; print "Usage: make <target>"} \
		/^##@/ {printf "\n%s\n", substr($$0, 5)} \
		/^[[:alnum:]._-]+:.*## / {printf "  %-22s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

##@ Build

.PHONY: artifacts
artifacts:
	mkdir -p "$(ARTIFACTS_DIR)"

# A bare filename must run from this checkout, even if PATH has another copy.
local-bin = $(if $(findstring /,$(1)),$(1),./$(1))

.PHONY: build install serve
build: ## Build the CLI and daemon (BIN= overrides the output path)
	go build -o "$(BIN)" ./cmd/quiesce

install: ## Install quiesce into GOBIN
	go install ./cmd/quiesce

serve: build ## Run the foreground daemon (ARGS= passes serve flags)
	exec "$(call local-bin,$(BIN))" serve $(ARGS)

##@ Release

VERSION ?=
export VERSION

.PHONY: release test.release
release: ## Build static Linux binaries and SHA256SUMS (VERSION=X.Y.Z)
	if ! [[ "$$VERSION" =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$$ ]]; then
		echo 'Set VERSION to a stable tag such as 0.1.0' >&2
		exit 1
	fi
	mkdir -p "$(RELEASE_DIR)"
	for arch in amd64 arm64; do
		CGO_ENABLED=0 GOOS=linux GOARCH=$$arch go build -mod=readonly -trimpath -buildvcs=false \
			-ldflags="-s -w -X main.version=$$VERSION" -o "$(RELEASE_DIR)/quiesce-linux-$$arch" ./cmd/quiesce
	done
	cp LICENSE "$(RELEASE_DIR)/"
	cd "$(RELEASE_DIR)"
	sha256sum quiesce-linux-amd64 quiesce-linux-arm64 LICENSE >| SHA256SUMS
	sha256sum --check SHA256SUMS

test.release: release ## Check the release binary and scratch image on the local Linux architecture
	arch=$$(go env GOHOSTARCH)
	bin="$(RELEASE_DIR)/quiesce-linux-$$arch"
	test "$$("$$bin" --version)" = "quiesce version $$VERSION"
	"$$bin" validate --config examples/quiesce.yaml
	image="quiesce:check-$$VERSION-$$arch"
	docker buildx build --platform "linux/$$arch" --load -t "$$image" -f Dockerfile "$(RELEASE_DIR)"
	run=(docker run --rm --pull never --network none --read-only --cap-drop ALL --security-opt no-new-privileges)
	test "$$("$${run[@]}" "$$image" --version)" = "quiesce version $$VERSION"
	"$${run[@]}" -i "$$image" validate --config - < examples/quiesce.yaml

##@ Lint

.PHONY: lint lint.vet lint.golangci lint.fix lint.fmt go.format lint.shellcheck lint.matrix lint.gitattributes lint.pre-commit
lint: lint.vet lint.golangci lint.shellcheck lint.matrix lint.gitattributes lint.pre-commit ## Run all linters

lint.vet: ## Run go vet
	go vet ./...

lint.golangci: ## Run golangci-lint
	$(GO_GOLANGCI_LINT_CMD) run --timeout=$(GO_GOLANGCI_LINT_TIMEOUT) --show-stats $(ARGS)

lint.fix: ## Run golangci-lint with --fix
	$(GO_GOLANGCI_LINT_CMD) run --timeout=$(GO_GOLANGCI_LINT_TIMEOUT) --fix --show-stats $(ARGS)

lint.fmt: ## Check Go formatting without writing
	$(GO_GOLANGCI_LINT_CMD) fmt --diff

go.format: ## Format Go source with golines, gofumpt, goimports and gci
	go run github.com/segmentio/golines@latest --max-len=$(GO_LINE_LENGTH) --no-reformat-tags --ignore-generated --write-output .
	go run mvdan.cc/gofumpt@latest -l -w -modpath . .
	go run golang.org/x/tools/cmd/goimports@latest -l -w .
	go run github.com/daixiang0/gci@latest write --skip-generated -s standard -s default -s 'prefix($(GO_MOD_ID))' .

lint.shellcheck: ## Check shell scripts
	find scripts -type f -name '*.sh' -exec shellcheck --format=gcc {} +

lint.matrix: ## Check test references in the recovery failure matrix
	scripts/check-failure-matrix.sh

# Include new files during local development, before they enter the index.
lint.gitattributes: ## Check explicit .gitattributes rules
	git ls-files --cached --others --exclude-standard -z | scripts/gitattributes-check.sh

lint.pre-commit: ## Run pre-commit on tracked and untracked source files
	git ls-files --cached --others --exclude-standard -z | xargs -0 -r $(PRE_COMMIT) run --files

##@ Test

.PHONY: test test.repeat test.coverage test.check-coverage test.integration
test test.repeat test.coverage: test.check-coverage

test.check-coverage: ## Test the coverage checker with simulated go tool cover output
	scripts/test-check-coverage.sh

# Keep these recipes independent so a combined invocation runs both suites.
test: ## Run tests with the race detector (ARGS= passes go test flags)
	$(GO_TEST_CMD) -v -race $(GO_TEST_TAGS_FLAG) $(ARGS) $(GO_MOD_ID)/...

test.repeat: ## Repeat tests with shuffled execution order
	$(GO_TEST_CMD) -v -race -count=$(GO_TEST_REPEAT_COUNT) -shuffle=$(GO_TEST_SHUFFLE) $(GO_TEST_TAGS_FLAG) $(ARGS) $(GO_MOD_ID)/...

test.coverage: override GO_TEST_TAGS := coverage $(GO_TEST_TAGS)
test.coverage: | artifacts ## Write coverage reports and check GO_TEST_COVERAGE_THRESHOLD
	profile="$(ARTIFACTS_DIR)/coverage.out"
	$(GO_TEST_CMD) -v -race $(ARGS) $(GO_TEST_TAGS_FLAG) -coverpkg=$(GO_MOD_ID)/... \
		-covermode=atomic -coverprofile="$$profile.tmp" $(GO_MOD_ID)/...
	grep -vE '$(or $(GO_TEST_COVERAGE_EXCLUDE),^$$)' "$$profile.tmp" >| "$$profile"
	go tool cover -func="$$profile"
	go tool cover -html="$$profile" -o "$(ARTIFACTS_DIR)/coverage.html"
	./scripts/check-coverage.sh "$$profile" "$(GO_TEST_COVERAGE_THRESHOLD)"

# CI passes the native release binary. A missing artifact must fail the test.
test.integration: $(if $(INTEGRATION_BIN),$(INTEGRATION_BIN),build) ## Test Docker recovery with an optional INTEGRATION_BIN
	INTEGRATION_BIN="$(call local-bin,$(or $(INTEGRATION_BIN),$(BIN)))" scripts/test-integration.sh

##@ Docker tests

GO_DOCKER_CACHES = \
	--mount "type=volume,src=$(GO_DOCKER_MOD_CACHE_VOLUME),dst=/mod" \
	--mount "type=volume,src=$(GO_DOCKER_BUILD_CACHE_VOLUME),dst=/build"

# Docker creates new volumes as root. Only mount the caches to set ownership.
.PHONY: test.docker.cache
test.docker.cache:
	docker run --rm --network none $(GO_DOCKER_CACHES) $(GO_DOCKER_IMAGE) \
		chown "$$(id -u):$$(id -g)" /mod /build

.PHONY: test.docker test.docker.repeat test.docker.coverage
test.docker: ## Run tests in a Go container
test.docker.repeat: ## Repeat shuffled tests in a Go container
test.docker.coverage: | artifacts ## Write coverage reports from a Go container
test.docker test.docker.repeat test.docker.coverage: test.docker.cache
	mounts=()
	if [[ "$@" == test.docker.coverage ]]; then
		mounts+=(--mount "type=bind,src=$$(realpath "$(ARTIFACTS_DIR)"),dst=/out")
	fi
	docker run --rm --init --user "$$(id -u):$$(id -g)" \
		-e HOME=/tmp -e GOPATH=/tmp/go -e GOMODCACHE=/mod -e GOCACHE=/build \
		-e GOPROXY -e ARGS -e GO_TEST_TAGS -e GO_GOTESTSUM_VERSION -e GO_GOTESTSUM_ARGS \
		-e GO_TEST_REPEAT_COUNT -e GO_TEST_SHUFFLE \
		-e GO_TEST_COVERAGE_THRESHOLD -e GO_TEST_COVERAGE_EXCLUDE \
		$(GO_DOCKER_CACHES) "$${mounts[@]}" -v "$(CURDIR):/src:ro" -w /src \
		$(GO_DOCKER_IMAGE) make $(subst .docker,,$@) ARTIFACTS_DIR=/out
