GOLANGCI_LINT_VERSION := v2.12.2
GOVULNCHECK_VERSION := v1.1.4
GOLICENSES_VERSION := v2.0.1
GITLEAKS_VERSION := v8.30.1
SQLC_VERSION := v1.31.1
SQLC_OUTPUT := internal/store/postgres/internal/dbgen

.PHONY: tools release-tools lint openapi docs sqlc-generate sqlc-check build test test-short test-postgres vuln licenses secrets-current secrets-history deploy-verify check release-check verify

HARNESS_MODULE := test/e2e
TEST_TIMEOUT ?= 30m
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)
LICENSE_FLAGS := --allowed_licenses=Apache-2.0,BSD-2-Clause,BSD-3-Clause,MIT,ISC,MPL-2.0 \
	--ignore github.com/open-cluster/oc-control-plane

tools:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	go install github.com/zricethezav/gitleaks/v8@$(GITLEAKS_VERSION)
	go install github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION)

release-tools: tools
	go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
	go install github.com/google/go-licenses/v2@$(GOLICENSES_VERSION)

lint:
	gofmt -l . | (! grep .)
	go vet ./...
	cd $(HARNESS_MODULE) && go vet ./...
	golangci-lint run
	cd $(HARNESS_MODULE) && golangci-lint run

openapi:
	sh scripts/openapi.sh

docs:
	sh scripts/openapi.sh docs/api/openapi.yaml
	git diff --exit-code -- docs/api/openapi.yaml
	node scripts/validate-docs.mjs

sqlc-generate:
	test "$$(sqlc version)" = "$(SQLC_VERSION)"
	rm -f $(SQLC_OUTPUT)/*.go
	sqlc generate

sqlc-check: sqlc-generate
	git diff --exit-code HEAD -- $(SQLC_OUTPUT)
	test -z "$$(git ls-files --others --exclude-standard -- $(SQLC_OUTPUT))"

build:
	CGO_ENABLED=0 go build -trimpath -buildvcs=false -ldflags "$(LDFLAGS)" ./...
	cd $(HARNESS_MODULE) && CGO_ENABLED=0 go build -trimpath -buildvcs=false ./...

# Keep one package from reaping another package's shared-session containers.
test:
	CGO_ENABLED=1 go test -p 1 -race -count=1 -timeout $(TEST_TIMEOUT) ./...
	cd $(HARNESS_MODULE) && CGO_ENABLED=1 go test -race -count=1 -timeout $(TEST_TIMEOUT) ./...

test-short:
	CGO_ENABLED=0 go test -short -count=1 -timeout $(TEST_TIMEOUT) ./...
	cd $(HARNESS_MODULE) && CGO_ENABLED=0 go test -short -count=1 -timeout $(TEST_TIMEOUT) ./...

test-postgres:
	OC_REQUIRE_CONTAINERS=1 CGO_ENABLED=1 go test -race -count=1 -timeout $(TEST_TIMEOUT) ./test/postgres

vuln:
	govulncheck ./...
	cd $(HARNESS_MODULE) && govulncheck ./...

licenses:
	GOROOT="$$(go env GOROOT)" go-licenses check ./... $(LICENSE_FLAGS)
	cd $(HARNESS_MODULE) && GOROOT="$$(go env GOROOT)" go-licenses check ./... $(LICENSE_FLAGS)

secrets-current:
	gitleaks dir . --config .gitleaks.toml --redact --exit-code 1

secrets-history:
	gitleaks git . --config .gitleaks.toml --redact --exit-code 1 --log-opts="--all --full-history"

deploy-verify:
	docker compose -f deploy/compose/compose.yaml config --no-interpolate > /dev/null
	helm lint ./deploy/helm/opencluster --set server.publicURL=https://opencluster.example.com \
		--set image.repository=registry.example.com/opencluster --set image.tag=v0.1.0
	helm template opencluster ./deploy/helm/opencluster \
		--set server.publicURL=https://opencluster.example.com \
		--set image.repository=registry.example.com/opencluster --set image.tag=v0.1.0 \
		--set relay.enabled=true \
		--set relay.tls.existingSecret=opencluster-relay-tls \
		--set-json 'relay.spkiPins=["AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="]' \
		> /dev/null
	docker build --file deploy/compose/Dockerfile --tag opencluster-control-plane:ci .
	OC_REQUIRE_CONTAINERS=1 go test -count=1 ./test/deployment

check: openapi docs sqlc-check lint build test-short test-postgres secrets-current

release-check: openapi docs sqlc-check lint build test vuln licenses deploy-verify secrets-history

verify: release-check
