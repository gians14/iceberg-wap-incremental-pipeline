.PHONY: install
install: ## Install the virtual environment, install the pre-commit hooks and set up everything
	@echo "🚀 Installing environment and dependencies"
	@uv sync
	@echo "🚀 Installing pre-commit hooks"
	@uv run pre-commit install

.PHONY: update
update: ## Resolve all dependencies of the project and write the exact versions into uv.lock
	@echo "🚀 Updating virtual environment and uv.lock based on pyproject.toml"
	@uv sync

.PHONY: delete-env
delete-env: ## Resolve all dependencies of the project and write the exact versions into uv.lock
	@echo "🗑️ Deleting virtual environment and uv.lock based on pyproject.toml"
	@rm -rf .venv
	@rm -rf uv.lock

.PHONY: check
check: ## Run code quality tools and dbt-checkpoint
	@echo "🚀 Linting code: Running pre-commit with uv"
	@uv run pre-commit run -a --hook-stage manual

.PHONY: uv-lock
uv-lock: ## Generate new uv.lock file
	@echo "🚀 Generating new uv lock file consistent with 'pyproject.toml'"
	@uv lock --locked

.PHONY: test
test: ## Test the code with pytest
	@echo "🚀 Testing code: Running pytest"
	@uv run pytest tests -vv

.PHONY: build
build: clean-build ## Build wheel file using uv
	@echo "🚀 Creating wheel file"
	@uv build

.PHONY: clean-build
clean-build: ## clean build artifacts
	@rm -rf dist

.PHONY: help
help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

.DEFAULT_GOAL := help
