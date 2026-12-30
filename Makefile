GO ?= go
# An application: what is left uncovered is mostly process-level failure paths.
COVER_MIN ?= 90
COUNT ?= 10
MODULES := . api sdk/go

# Inside the Luminyra workspace, build against the local libraries in
# ../go.work; a standalone checkout uses the versions in go.mod.
WORKSPACE := $(abspath $(dir $(lastword $(MAKEFILE_LIST)))../go.work)
export GOWORK ?= $(if $(wildcard $(WORKSPACE)),$(WORKSPACE),off)

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix lint test cover check vuln build run image

help: ## List targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-12s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

define in_modules
	@set -e; for module in $(MODULES); do (cd "$$module" && $(1)); done
endef

fmt: ## Format Go files
	gofmt -w .

fmt-check: ## Check formatting
	@files="$$(gofmt -l .)" || exit 1; \
	test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }

TIDY = GOWORK=off $(GO) mod tidy -diff

tidy: ## Verify module metadata against the selected dependencies
	$(call in_modules,$(TIDY))

vet: ## Run static analysis in every module
	$(call in_modules,$(GO) vet ./...)

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@test -f go.mod && find . -name go.mod -not -path './.git/*' -exec sh -c ' \
		status=0; for mod do \
			dir=$${mod%/*}; out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
			if [ -n "$$out" ]; then printf "%s\n" "$$out"; status=1; fi; \
		done; exit $$status' sh {} +

lint: ## Run golangci-lint with .golangci.yml in every module (not part of check)
	$(call in_modules,golangci-lint run --config $(CURDIR)/.golangci.yml ./...)

test: ## Run tests
	$(call in_modules,$(GO) test -count=1 ./...)

# The examples are tested, but not counted: they are documentation.
cover: ## Verify coverage with randomized race tests in each module
	@set -eu; tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	for module in $(MODULES); do (cd "$$module" && \
		pkg=. && if [ "$$module" = "." ]; then \
			$(GO) list ./... > "$$tmp/packages" && \
			grep -v '/examples/' "$$tmp/packages" > "$$tmp/included" && \
			pkg=$$(paste -sd, "$$tmp/included"); \
		fi && \
		$(GO) test -race -shuffle=on -count=1 -coverpkg="$$pkg" -coverprofile="$$tmp/cover" ./... && \
		$(GO) tool cover -func="$$tmp/cover" > "$$tmp/report" && \
		awk -v min="$(COVER_MIN)" '/^total:/ { print; ok = ($$NF+0 >= min) } END { exit !ok }' "$$tmp/report"); done

vuln: ## Scan for reachable vulnerabilities
	$(call in_modules,govulncheck ./...)


check: fmt-check tidy vet fix cover ## Run the repository checks

build: ## Build bin/pier
	CGO_ENABLED=0 $(GO) build -trimpath -o bin/pier ./cmd/pier

run: ## Run pier with the configuration file CONFIG, examples/pier.toml by default
	$(GO) run ./cmd/pier -config $(or $(CONFIG),examples/pier.toml)

image: ## Build the pier image from the workspace root, using go.work
	docker build --build-arg GOPROXY="$$($(GO) env GOPROXY)" -f Dockerfile -t pier:dev ..
