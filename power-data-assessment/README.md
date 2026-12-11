# power-data-product

Daily state-level electricity demand, supply and shortfall for Indian states — built on
Grid-India NLDC Daily PSP reports cross-checked against RLDC daily PSP reports.

## Quick start (offline, using committed samples)

```bash
uv sync
make all        # ingest → parse → build → dq → demo
make test       # full test suite
```

## Stack

Python 3.12 · PySpark 4.x · Delta Lake · Pydantic v2 · Pandera · Typer · httpx

## Docs

- `docs/design.md` — source selection, architecture, trade-offs
- `docs/data_dictionary.md` — column definitions and derivations
- `docs/known_limitations.md` — gaps, assumptions, licence notes
- `docs/source_registry.md` — URL templates and access notes per source
