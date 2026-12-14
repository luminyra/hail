GO ?= go
COVER_MIN ?= 95
COUNT ?= 10
# internal/integration is a separate module with the PostgreSQL driver for
# make integration; it is not part of the checks.
MODULES := .
export GOWORK := off

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix test cover examples check vuln bench integration

help: ## List targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-12s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

define in_modules
	@set -e; for module in $(MODULES); do (cd "$$module" && $(1)); done
endef

fmt: ## Format Go files
	gofmt -w .

fmt-check: ## Check formatting
	@test -z "$$(gofmt -l .)"

ifeq ($(GOWORK),off)
TIDY = $(GO) mod tidy -diff
else
TIDY = python3 "$(CURDIR)/scripts/check-tidy.py" "$(GO)"
endif

tidy: ## Verify module metadata against the selected dependencies
	$(call in_modules,$(TIDY))

vet: ## Run static analysis in every module
	$(call in_modules,$(GO) vet ./...)

fix: ## Show Go modernizations
	$(call in_modules,$(GO) fix -diff ./...)

test: ## Run tests
	$(call in_modules,$(GO) test -count=1 ./...)

cover: ## Verify coverage with randomized race tests in each module
	@set -eu; tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	for module in $(MODULES); do (cd "$$module" && \
		pkg=. && if [ "$$module" = "." ]; then pkg=./...; fi && \
		$(GO) test -race -shuffle=on -count=1 -coverpkg="$$pkg" -coverprofile="$$tmp/cover" ./... && \
		$(GO) tool cover -func="$$tmp/cover" | awk -v min="$(COVER_MIN)" '/^total:/ { print; exit ($$NF+0 < min) }'); done

vuln: ## Scan for reachable vulnerabilities
	$(call in_modules,govulncheck ./...)

examples: ## Verify the package examples
	$(call in_modules,$(GO) test -count=1 -run='^Example' ./...)

check: fmt-check tidy vet cover examples ## Run the repository checks

bench: ## Benchmark signing and verification
	$(GO) test -run='^$$' -bench=. -benchmem -count=$(COUNT) .

integration: ## Run the queue and dispatcher against a disposable PostgreSQL server
	GO="$(GO)" ./integration.sh
