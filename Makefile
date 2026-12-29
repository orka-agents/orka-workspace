SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c

CONTROLLER_TOOLS_VERSION := v0.20.0
LOCALBIN := $(CURDIR)/bin
CONTROLLER_GEN := $(LOCALBIN)/controller-gen-$(CONTROLLER_TOOLS_VERSION)
GOLANGCI_LINT_VERSION := v2.16.0
GOLANGCI_LINT := $(LOCALBIN)/golangci-lint-$(GOLANGCI_LINT_VERSION)

.PHONY: all build test lint check generate manifests check-generated check-boundaries controller-gen golangci-lint

all: build

build:
	go build ./...
	cd providers && go build ./...
	cd hack/external-substrate-e2e && go build ./...

test:
	go test -race ./...
	cd providers && go test -race ./...
	cd hack/external-substrate-e2e && go test -race ./...
	cd providers && go run ./fake/cmd/orka-workspace-fake --conformance

lint: golangci-lint
	@files="$$(gofmt -l api sdk conformance providers)"; test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }
	go vet ./...
	cd providers && go vet ./...
	cd hack/external-substrate-e2e && go vet ./...
	"$(GOLANGCI_LINT)" run ./api/... ./sdk/... ./conformance/... ./policy/...
	cd providers && "$(GOLANGCI_LINT)" run --config "$(CURDIR)/.golangci.yml" ./...

check: build lint test check-generated check-boundaries

generate: controller-gen
	"$(CONTROLLER_GEN)" object:headerFile=hack/boilerplate.go.txt paths=./api/...

manifests: controller-gen
	"$(CONTROLLER_GEN)" crd:allowDangerousTypes=true,generateEmbeddedObjectMeta=true paths=./api/... output:crd:artifacts:config=config/crd/bases

check-generated: controller-gen
	bash scripts/check-generated.sh "$(CONTROLLER_GEN)"
	bash providers/fake/check-generated.sh "$(CONTROLLER_GEN)"
	bash scripts/check-provider-generated.sh "$(CONTROLLER_GEN)" sandbox
	bash scripts/check-provider-generated.sh "$(CONTROLLER_GEN)" substrate

check-boundaries:
	python3 scripts/check-boundaries.py

controller-gen: $(CONTROLLER_GEN)

$(CONTROLLER_GEN):
	mkdir -p "$(LOCALBIN)"
	GOBIN="$(LOCALBIN)" go install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_TOOLS_VERSION)
	mv "$(LOCALBIN)/controller-gen" "$@"

golangci-lint: $(GOLANGCI_LINT)

$(GOLANGCI_LINT):
	mkdir -p "$(LOCALBIN)"
	GOBIN="$(LOCALBIN)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	mv "$(LOCALBIN)/golangci-lint" "$@"
