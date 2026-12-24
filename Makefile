# massive — common development tasks.
#
# Self-documenting: every target has a `## description` comment and `##@`
# lines start a section. Run `make` or `make help` to list them.

CARGO      ?= cargo
MDBOOK     ?= mdbook
BOOK_DIR   := docs/book
BIN        := target/release/massive
API_CRATES := -p massive-core -p massive-ta -p massive-mcp

.DEFAULT_GOAL := help
.PHONY: e2e-analysis help build release install run mcp \
        test test-ta test-core test-cli e2e bench check ci \
        fmt fmt-check lint \
        docs docs-serve api-docs catalog cli-docs \
        clean

##@ Help

help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"; printf "Usage: make \033[36m<target>\033[0m\n"} \
		/^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2 } \
		/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

##@ Build

build: ## Debug build of the whole workspace
	$(CARGO) build

release: ## Optimized `massive` binary (target/release/massive)
	$(CARGO) build --release -p massive-cli

install: ## Install `massive` into ~/.cargo/bin
	$(CARGO) install --locked --path crates/massive-cli

run: build ## Run the CLI with ARGS, e.g. `make run ARGS="datasets"`
	$(CARGO) run -q -p massive-cli -- $(ARGS)

mcp: build ## Start the MCP server on stdio
	$(CARGO) run -q -p massive-cli -- mcp

##@ Test

test: ## Unit tests (no network or credentials; what CI runs)
	$(CARGO) test --locked

test-ta: ## Unit tests of the indicator crate only
	$(CARGO) test -p massive-ta

test-core: ## Unit tests of massive-core only
	$(CARGO) test -p massive-core

test-cli: ## CLI and MCP tests that need no market data
	$(CARGO) test -p massive-cli

e2e: ## End-to-end tests on REAL Massive data with your credentials (~100 MB)
	scripts/e2e.sh

e2e-analysis: release ## Analysis tests on your configured lake (read-only)
	MASSIVE_E2E_BIN=$(abspath $(BIN)) $(CARGO) test -p massive-cli --locked --test analysis_e2e -- --ignored --nocapture --test-threads 3

bench: ## Parse-throughput benchmark of the streaming converter
	$(CARGO) test --release -p massive-core bench_parallel -- --ignored --nocapture

##@ Quality

fmt: ## Format all code
	$(CARGO) fmt

fmt-check: ## Check formatting (fails if `make fmt` would change files)
	$(CARGO) fmt --check

lint: ## Clippy on all targets, warnings as errors
	$(CARGO) clippy --all-targets --locked -- -D warnings

check: fmt-check lint test ## Everything CI checks: formatting, lints, unit tests

ci: check api-docs ## `check` plus a warning-free API docs build

##@ Documentation

docs: ## Build the documentation site (docs/book/book)
	$(MDBOOK) build $(BOOK_DIR)

docs-serve: ## Serve the documentation site locally with live reload
	$(MDBOOK) serve $(BOOK_DIR) --open

api-docs: ## Build the rustdoc API reference (warnings are errors)
	RUSTDOCFLAGS="-D warnings" $(CARGO) doc --no-deps --locked $(API_CRATES)

catalog: ## Regenerate the indicator catalog page from the code
	UPDATE_DOCS=1 $(CARGO) test -p massive-ta docs

cli-docs: release ## Regenerate the CLI reference page from `--help`
	@{ \
	  echo "# CLI reference"; echo; \
	  echo "<!-- Captured from \`massive --help\` / \`massive <command> --help\`. Regenerate with \`make cli-docs\`. -->"; \
	  echo; echo "## massive"; echo; echo '```text'; $(BIN) --help; echo '```'; \
	  for c in config datasets sync backfill query polars bars tickers functions model "model train" "model list" "model show" "model predict" "model delete" indicators market screen analyze doctor verify prune backup restore storage mcp "config set" "storage use" "storage move" "storage push" export live "live run" "live install-service"; do \
	    echo; echo "## massive $$c"; echo; echo '```text'; $(BIN) $$c --help; echo '```'; \
	  done; \
	} > $(BOOK_DIR)/src/reference/cli.md
	@echo "wrote $(BOOK_DIR)/src/reference/cli.md"

##@ Cleanup

clean: ## Remove build output and the built documentation site
	$(CARGO) clean
	rm -rf $(BOOK_DIR)/book
