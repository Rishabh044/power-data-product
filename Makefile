.PHONY: all ingest parse build dq demo test lint typecheck clean

PYTHON := uv run python
POWERDP := uv run powerdp

# ── Full pipeline (offline, from samples/) ───────────────────────────────────
all: ingest parse build dq

ingest:
	$(POWERDP) ingest --offline

parse:
	$(POWERDP) parse

build:
	$(POWERDP) build

dq:
	$(POWERDP) dq

# ── Correction demo ───────────────────────────────────────────────────────────
demo:
	@echo "=== Step 1: build from v1 samples ==="
	$(POWERDP) ingest --offline --samples-dir samples/v1
	$(POWERDP) parse
	$(POWERDP) build
	$(POWERDP) dq
	@echo "=== Step 2: rerun — expect zero delta ==="
	$(POWERDP) ingest --offline --samples-dir samples/v1
	$(POWERDP) parse
	$(POWERDP) build --assert-no-change
	@echo "=== Step 3: inject corrected file ==="
	cp samples/v2_corrections/* samples/v1/ 2>/dev/null || true
	$(POWERDP) ingest --offline --samples-dir samples/v1
	$(POWERDP) parse
	$(POWERDP) build
	$(POWERDP) dq
	@echo "=== Demo complete — check audit.dq_results for REVISED flag ==="

# ── Tests ─────────────────────────────────────────────────────────────────────
dashboard:
	uv sync --extra dashboard
	uv run streamlit run dashboard/app.py

test:
	uv sync --extra dev
	uv run pytest tests/ -v

test-unit:
	uv run pytest tests/unit/ tests/dq/ -v

test-spark:
	uv run pytest tests/spark/ -v -m spark

test-e2e:
	uv run pytest tests/e2e/ -v -m e2e

test-agent:
	uv run pytest tests/agent/ -v -m agent

# ── Code quality ──────────────────────────────────────────────────────────────
lint:
	uv run ruff check src/ tests/
	uv run ruff format --check src/ tests/

format:
	uv run ruff format src/ tests/
	uv run ruff check --fix src/ tests/

typecheck:
	uv run mypy src/

# ── Housekeeping ──────────────────────────────────────────────────────────────
clean:
	rm -rf data/ spark-warehouse/ metastore_db/ derby.log warehouse/ checkpoints/
	rm -rf .pytest_cache/ .mypy_cache/ .ruff_cache/
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
