GO ?= go
COVER_MIN ?= 95
COUNT ?= 10
# MODULES are tested and covered. internal/integration is a separate module
# with the PostgreSQL driver for make integration: its tests need a database,
# so it is tidied and vetted with the rest but run only by make integration.
MODULES := .
ALL_MODULES := $(MODULES) internal/integration
export GOWORK := off

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix test cover check vuln bench integration

help: ## List targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-12s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

define in_modules
	@set -e; for module in $(MODULES); do (cd "$$module" && $(1)); done
endef

define in_all_modules
	@set -e; for module in $(ALL_MODULES); do (cd "$$module" && $(1)); done
endef

fmt: ## Format Go files
	gofmt -w .

fmt-check: ## Check formatting
	@files="$$(gofmt -l .)" || exit 1; \
	test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }

TIDY = GOWORK=off $(GO) mod tidy -diff

tidy: ## Verify module metadata against the selected dependencies
	$(call in_all_modules,$(TIDY))

vet: ## Run static analysis in every module
	$(call in_all_modules,$(GO) vet ./...)

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@test -f go.mod && find . -name go.mod -not -path './.git/*' -exec sh -c ' \
		status=0; for mod do \
			dir=$${mod%/*}; out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
			if [ -n "$$out" ]; then printf "%s\n" "$$out"; status=1; fi; \
		done; exit $$status' sh {} +

test: ## Run tests
	$(call in_modules,$(GO) test -count=1 ./...)

cover: ## Verify coverage with randomized race tests in each module
	@set -eu; tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	for module in $(MODULES); do (cd "$$module" && \
		pkg=. && if [ "$$module" = "." ]; then pkg=./...; fi && \
		$(GO) test -race -shuffle=on -count=1 -coverpkg="$$pkg" -coverprofile="$$tmp/cover" ./... && \
		$(GO) tool cover -func="$$tmp/cover" > "$$tmp/report" && \
		awk -v min="$(COVER_MIN)" '/^total:/ { print; ok = ($$NF+0 >= min) } END { exit !ok }' "$$tmp/report"); done

vuln: ## Scan for reachable vulnerabilities
	$(call in_all_modules,govulncheck ./...)


check: fmt-check tidy vet fix cover ## Run the repository checks

bench: ## Benchmark signing and verification
	$(GO) test -run='^$$' -bench=. -benchmem -count=$(COUNT) .

integration: ## Run the queue and dispatcher against a disposable PostgreSQL server
	GO="$(GO)" ./scripts/integration.sh
