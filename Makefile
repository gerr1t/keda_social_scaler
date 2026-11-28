# keda-social-scaler: run `make help` for targets.
IMAGE        ?= ghcr.io/gerr1t/keda_social_scaler
VERSION      ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT       ?= $(shell git rev-parse HEAD 2>/dev/null || echo unknown)
BUILD_DATE   ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
CHART        := deploy/helm/keda-social-scaler
LDFLAGS      := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.buildDate=$(BUILD_DATE)
KEDA_VERSION ?= v2.21.1
KEDA_PROTO   := https://raw.githubusercontent.com/kedacore/keda/$(KEDA_VERSION)/pkg/scalers/externalscaler

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n",$$1,$$2}'

.PHONY: build
build: ## Build the binary into bin/
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/keda-social-scaler ./cmd/keda-social-scaler

.PHONY: test
test: ## Unit and in-process gRPC tests with the race detector and coverage
	go test -race -coverprofile=coverage.out ./...
	@go tool cover -func=coverage.out | tail -1

.PHONY: test-e2e
test-e2e: ## End-to-end test on kind with KEDA (needs docker, kind, helm, kubectl)
	./test/e2e/kind.sh

.PHONY: check-fmt
check-fmt: ## Fail when files are not gofmt'ed
	@test -z "$$(gofmt -l .)" || (gofmt -l .; echo "run: gofmt -w ."; exit 1)

.PHONY: lint
lint: ## Run golangci-lint
	golangci-lint run ./...

.PHONY: vuln
vuln: ## Run govulncheck
	go run golang.org/x/vuln/cmd/govulncheck@latest ./...

.PHONY: docker-build
docker-build: ## Build the container image for the local platform
	docker build --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) --build-arg BUILD_DATE=$(BUILD_DATE) -t $(IMAGE):$(VERSION) .

.PHONY: helm-lint
helm-lint: ## Lint the Helm chart
	helm lint $(CHART) --strict

.PHONY: manifests
manifests: ## Regenerate deploy/manifests.yaml from the chart
	./hack/gen-manifests.sh

.PHONY: check-manifests
check-manifests: manifests ## Fail when deploy/manifests.yaml is out of date
	@git diff --exit-code deploy/manifests.yaml || (echo "run: make manifests"; exit 1)

.PHONY: proto
proto: ## Re-vendor KEDA's externalscaler proto and generated code (KEDA_VERSION=vX.Y.Z)
	for f in externalscaler.proto externalscaler.pb.go externalscaler_grpc.pb.go; do \
		curl -fsSL $(KEDA_PROTO)/$$f -o internal/externalscaler/$$f || exit 1; done
	sed -i.bak 's/`v[0-9.]*`/`$(KEDA_VERSION)`/' internal/externalscaler/README.md && rm internal/externalscaler/README.md.bak
	go build ./...
