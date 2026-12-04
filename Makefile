.PHONY: install lint format test check ingest-sample docker-build docker-run clean

install:  ## Install package + dev tools and git hooks
	pip install -e ".[dev]"
	pre-commit install

lint:  ## Lint and check formatting (same as CI)
	ruff check .
	ruff format --check .

format:  ## Auto-fix lint issues and format code
	ruff check --fix .
	ruff format .

test:  ## Run unit tests with coverage
	pytest

check: lint test  ## Everything CI runs

ingest-sample:  ## Small real extraction: NJ claims, 2 pages
	flood-pipeline ingest nfip-claims --state NJ --max-pages 2

docker-build:
	docker build -t flood-pipeline:dev .

docker-run:
	docker run --rm -v "$$(pwd)/data:/app/data" flood-pipeline:dev ingest nfip-claims --state NJ --max-pages 2

clean:
	rm -rf .pytest_cache .ruff_cache .coverage build *.egg-info src/*.egg-info
