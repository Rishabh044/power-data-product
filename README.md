# power-data-product

Daily state-level electricity demand, supply and shortfall for Indian states — built on
Grid-India NLDC Daily PSP reports cross-checked against RLDC daily PSP reports.

## Quick start (offline, using committed samples)

```bash
uv sync
make all        # ingest → parse → build → dq
make test       # full test suite
```

## Dashboard

Interactive Streamlit dashboard over the gold Delta table.

```bash
# Install dashboard dependencies and launch
make dashboard

# Or directly
uv sync --extra dashboard
uv run streamlit run dashboard/app.py
```

Opens at **http://localhost:8501**. Requires `make all` to have been run first so the gold table exists.

The dashboard shows:
- Per-state KPI cards (total supplied, total shortage, max evening peak)
- Daily energy supplied and shortage trend lines
- Evening peak demand — met vs unmet stacked bar chart (faceted by state)
- Shortage % heatmap across states × dates
- Filterable raw gold data table

## Stack

Python 3.12 · PySpark 4.x · Delta Lake · Pydantic v2 · Pandera · Typer · httpx · Streamlit · Plotly

## Docs

- `docs/design.md` — source selection, architecture, trade-offs
- `docs/data_dictionary.md` — column definitions and derivations
- `docs/known_limitations.md` — gaps, assumptions, licence notes
- `docs/source_registry.md` — URL templates and access notes per source
