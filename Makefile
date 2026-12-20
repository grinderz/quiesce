MAKEFLAGS += --warn-undefined-variables

.ONESHELL:
.SHELLFLAGS := -o errtrace -o pipefail -o noclobber -o errexit -o nounset -c
SHELL := bash
.DEFAULT_GOAL := help

GO_GOLANGCI_LINT_VERSION ?= 2.16.0
GO_GOTESTSUM_VERSION ?= 1.13.0
PRE_COMMIT_VERSION ?= 4.7.0

GO_GOLANGCI_LINT_CMD ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v$(GO_GOLANGCI_LINT_VERSION)
GO_TEST_CMD ?= go run gotest.tools/gotestsum@v$(GO_GOTESTSUM_VERSION) --format testname --
PRE_COMMIT ?= uvx pre-commit@$(PRE_COMMIT_VERSION)
GO_DOCKER_IMAGE ?= golang:$(shell awk '/^go / {print $$2}' go.mod)-trixie
GO_TEST_REPEAT_COUNT ?= 2
GO_TEST_SHUFFLE ?= on
INTEGRATION_BIN ?=
ARGS ?=

##@ General

.PHONY: help
help: ## Display this help screen
	@awk 'BEGIN {FS = ":.*## "; print "Usage: make <target>"} \
		/^##@/ {printf "\n%s\n", substr($$0, 5)} \
		/^[[:alnum:]._-]+:.*## / {printf "  %-22s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

artifacts:
	mkdir -p $@

.PHONY: build install serve
build: | artifacts ## Build artifacts/quiesce
	go build -o artifacts/quiesce ./cmd/quiesce

install: ## Install quiesce into GOBIN
	go install ./cmd/quiesce

serve: build ## Run the foreground daemon (ARGS= passes serve flags)
	exec ./artifacts/quiesce serve $(ARGS)

##@ Release

VERSION ?=
export VERSION

.PHONY: release test.release
release: | artifacts ## Build static Linux binaries and SHA256SUMS (VERSION=vX.Y.Z)
	if ! [[ "$$VERSION" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$$ ]]; then
		echo 'Set VERSION to a stable tag such as v0.1.0' >&2
		exit 1
	fi
	mkdir -p artifacts/release
	for arch in amd64 arm64; do
		CGO_ENABLED=0 GOOS=linux GOARCH=$$arch go build -mod=readonly -trimpath -buildvcs=false \
			-ldflags="-s -w -X main.version=$$VERSION" -o "artifacts/release/quiesce-linux-$$arch" ./cmd/quiesce
	done
	cp LICENSE artifacts/release/
	cd artifacts/release
	sha256sum quiesce-linux-amd64 quiesce-linux-arm64 LICENSE >| SHA256SUMS
	sha256sum --check SHA256SUMS

test.release: release ## Check the release binary and scratch image on the local Linux architecture
	arch=$$(go env GOHOSTARCH)
	bin="artifacts/release/quiesce-linux-$$arch"
	test "$$("$$bin" --version)" = "quiesce version $$VERSION"
	"$$bin" validate --config examples/quiesce.yaml
	image="quiesce:check-$$VERSION-$$arch"
	docker buildx build --platform "linux/$$arch" --load -t "$$image" -f Dockerfile artifacts/release
	run=(docker run --rm --pull never --network none --read-only --cap-drop ALL --security-opt no-new-privileges)
	test "$$("$${run[@]}" "$$image" --version)" = "quiesce version $$VERSION"
	"$${run[@]}" -i "$$image" validate --config - < examples/quiesce.yaml

##@ Lint

.PHONY: lint lint.vet lint.golangci lint.fmt go.format lint.shellcheck lint.gitattributes lint.pre-commit
lint: lint.vet lint.golangci lint.shellcheck lint.gitattributes lint.pre-commit ## Run all linters

lint.vet: ## Run go vet
	go vet ./...

lint.golangci: ## Run golangci-lint
	$(GO_GOLANGCI_LINT_CMD) run --timeout=10m $(ARGS)

lint.fmt: ## Check Go formatting without writing
	$(GO_GOLANGCI_LINT_CMD) fmt --diff

go.format: ## Apply the same formatters used by lint.fmt
	$(GO_GOLANGCI_LINT_CMD) fmt

lint.shellcheck: ## Check shell scripts
	find scripts -type f -name '*.sh' -exec shellcheck --format=gcc {} +

# Include new files during local development, before they enter the index.
lint.gitattributes: ## Check explicit .gitattributes rules
	git ls-files --cached --others --exclude-standard -z | scripts/gitattributes-check.sh

lint.pre-commit: ## Run pre-commit on tracked and untracked source files
	git ls-files --cached --others --exclude-standard -z | xargs -0 -r $(PRE_COMMIT) run --files

##@ Test

.PHONY: test test.repeat test.coverage test.docker test.integration
test: ## Run tests with the race detector (ARGS= passes go test flags)
	$(GO_TEST_CMD) -race $(ARGS) ./...

test.repeat: ## Repeat tests with shuffled execution order
	$(GO_TEST_CMD) -race -count=$(GO_TEST_REPEAT_COUNT) -shuffle=$(GO_TEST_SHUFFLE) $(ARGS) ./...

test.coverage: | artifacts ## Write coverage.out and coverage.html to artifacts/
	$(GO_TEST_CMD) -race -coverpkg=./... -covermode=atomic -coverprofile=artifacts/coverage.out $(ARGS) ./...
	go tool cover -func=artifacts/coverage.out
	go tool cover -html=artifacts/coverage.out -o artifacts/coverage.html

test.docker: ## Run make test in a Go container using the version in go.mod
	docker run --rm --init --user "$$(id -u):$$(id -g)" \
		-e HOME=/tmp -e GOPATH=/tmp/go -e GOPROXY -e ARGS \
		-v "$(CURDIR):/src:ro" -w /src $(GO_DOCKER_IMAGE) make test

# CI passes the native release binary. A missing artifact must fail the test.
test.integration: $(if $(INTEGRATION_BIN),$(INTEGRATION_BIN),build) ## Test Docker recovery with an optional INTEGRATION_BIN
	scripts/test-integration.sh
