"""
Typer CLI — entry point for the full pipeline.

Commands:
  powerdp ingest   — download source files (or load from samples/ in --offline mode)
  powerdp parse    — extract raw rows from downloaded files
  powerdp build    — build bronze → silver → gold Delta tables
  powerdp dq       — run gold-layer DQ checks and print summary
  powerdp demo     — rerun + correction demo (also via `make demo`)
  powerdp agent    — interactive Q&A agent over gold data
"""

from __future__ import annotations

import uuid
from datetime import date, timedelta
from pathlib import Path
from typing import Annotated, Optional

import typer
from rich.console import Console

app = typer.Typer(name="powerdp", add_completion=False)
console = Console()

# Default window: 6–12 December 2026
_DEFAULT_START = date(2026, 12, 6)
_DEFAULT_END = date(2026, 12, 12)
_DATA_DIR = Path("data")


def _run_id() -> str:
    return f"run_{uuid.uuid4().hex[:8]}"


def _date_range(start: date, end: date) -> set[date]:
    return {start + timedelta(days=i) for i in range((end - start).days + 1)}


# ── ingest ────────────────────────────────────────────────────────────────────

@app.command()
def ingest(
    offline: Annotated[bool, typer.Option("--offline", help="Load from samples/ instead of live fetch")] = False,
    samples_dir: Annotated[Path, typer.Option(help="Path to committed sample files")] = Path("samples/v1"),
    start: Annotated[Optional[date], typer.Option(help="First data date")] = None,
    end: Annotated[Optional[date], typer.Option(help="Last data date")] = None,
) -> None:
    """Download NLDC and RLDC files for the target date window."""
    start = start or _DEFAULT_START
    end = end or _DEFAULT_END
    target_dates = _date_range(start, end)

    from powerdp.config import get_settings, reset_settings, Settings

    if offline:
        # In offline mode, copy samples to data/raw/
        import shutil
        dest = _DATA_DIR / "raw"
        dest.mkdir(parents=True, exist_ok=True)
        if samples_dir.exists():
            shutil.copytree(samples_dir, dest, dirs_exist_ok=True)
        console.print(f"[green]Offline mode: loaded samples from {samples_dir}[/green]")
        console.print("[dim]Run `powerdp parse` to extract rows and build the file manifest.[/dim]")
        return

    # Live fetch
    from powerdp.acquire import grid_india, rldc
    run = _run_id()
    dest = _DATA_DIR / "raw"

    console.print(f"[blue]Ingesting NLDC for {start} → {end}[/blue]")
    nldc_rows = grid_india.ingest_date_range(target_dates, dest, run)
    console.print(f"  NLDC: {len(nldc_rows)} manifest rows")

    for src in ("WRLDC", "NRLDC", "SRLDC"):
        console.print(f"[blue]Ingesting {src}[/blue]")
        rows = rldc.ingest_date_range(src, target_dates, dest, run)
        console.print(f"  {src}: {len(rows)} manifest rows")
        # Store rows for parse step (written to bronze in build command)


def _load_manifest_from_csv(csv_path: Path) -> None:
    """Parse MANIFEST.csv and populate the in-memory manifest for offline mode."""
    if not csv_path.exists():
        return
    import csv
    with csv_path.open() as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    console.print(f"  Manifest: {len(rows)} entries from {csv_path}")


# ── parse ─────────────────────────────────────────────────────────────────────

@app.command()
def parse(
    data_dir: Annotated[Path, typer.Option()] = _DATA_DIR,
) -> None:
    """Parse downloaded files → bronze.raw_rows."""
    from pathlib import Path as _Path
    import os

    from powerdp.acquire.http import detect_format
    from powerdp.parse import nldc_xls, rldc_pdf
    from powerdp.acquire.http import sha256_of_file
    from datetime import datetime

    raw_dir = data_dir / "raw"
    if not raw_dir.exists():
        console.print("[red]No raw files found. Run `powerdp ingest` first.[/red]")
        raise typer.Exit(1)

    from powerdp.models import FileManifestRow

    all_raw_rows = []
    manifest_rows = []

    for source_dir in raw_dir.iterdir():
        if not source_dir.is_dir():
            continue
        source_code = source_dir.name
        for date_dir in source_dir.iterdir():
            if not date_dir.is_dir():
                continue
            try:
                data_date = date.fromisoformat(date_dir.name)
            except ValueError:
                continue
            for file_path in sorted(date_dir.iterdir()):
                if file_path.suffix.lower() not in (".xls", ".xlsx", ".pdf"):
                    continue
                file_id = sha256_of_file(file_path)
                try:
                    if source_code == "NLDC":
                        rows = nldc_xls.parse(file_path, file_id, data_date)
                    else:
                        rows = rldc_pdf.parse(file_path, source_code, file_id, data_date)
                    all_raw_rows.extend(rows)
                    console.print(f"  Parsed {file_path.name}: {len(rows)} rows")
                    manifest_rows.append(FileManifestRow(
                        file_id=file_id,
                        source_code=source_code,
                        url=f"file://{file_path.absolute()}",
                        local_path=str(file_path),
                        http_status=200,
                        bytes=file_path.stat().st_size,
                        retrieved_at_utc=datetime.utcnow(),
                        data_date=data_date,
                        version_rank=1,
                    ))
                except Exception as exc:
                    console.print(f"  [yellow]Parse failed {file_path.name}: {exc}[/yellow]")

    if not all_raw_rows:
        console.print("[yellow]No rows parsed — check that sample files are present.[/yellow]")
        return

    # Write to bronze via Spark
    from powerdp.spark.session import get_spark
    from powerdp.spark.bronze import append_raw_rows, upsert_file_manifest

    spark = get_spark()
    bronze_raw = str(data_dir / "bronze" / "raw_rows")
    bronze_manifest = str(data_dir / "bronze" / "file_manifest")
    append_raw_rows(spark, all_raw_rows, bronze_raw)
    console.print(f"[green]Wrote {len(all_raw_rows)} raw rows to bronze[/green]")
    upsert_file_manifest(spark, manifest_rows, bronze_manifest)
    console.print(f"[green]Wrote {len(manifest_rows)} manifest rows to bronze[/green]")
    spark.stop()


# ── build ─────────────────────────────────────────────────────────────────────

@app.command()
def build(
    data_dir: Annotated[Path, typer.Option()] = _DATA_DIR,
    assert_no_change: Annotated[bool, typer.Option("--assert-no-change")] = False,
) -> None:
    """Build bronze → silver → gold Delta tables."""
    from delta import DeltaTable
    from powerdp.spark.session import get_spark
    from powerdp.spark.silver import build_silver
    from powerdp.spark.gold import build_gold, add_gold_constraints

    run = _run_id()
    spark = get_spark()

    bronze_manifest = str(data_dir / "bronze" / "file_manifest")
    bronze_raw = str(data_dir / "bronze" / "raw_rows")
    silver_path = str(data_dir / "silver" / "state_daily_observation")
    quarantine_path = str(data_dir / "silver" / "quarantine")
    gold_path = str(data_dir / "gold" / "fact_state_daily_power")
    dq_results_path = str(data_dir / "audit" / "dq_results")

    if not DeltaTable.isDeltaTable(spark, bronze_raw):
        console.print("[red]No bronze raw_rows table. Run `powerdp parse` first.[/red]")
        spark.stop()
        raise typer.Exit(1)

    console.print("[blue]Building silver...[/blue]")
    build_silver(spark, bronze_raw, bronze_manifest, silver_path, quarantine_path, run)

    console.print("[blue]Building gold...[/blue]")
    metrics = build_gold(spark, silver_path, gold_path, run, assert_idempotent=assert_no_change)
    console.print(f"  Gold MERGE: {metrics}")

    add_gold_constraints(spark, gold_path)

    spark.stop()
    console.print("[green]Build complete.[/green]")


# ── dq ────────────────────────────────────────────────────────────────────────

@app.command()
def dq(
    data_dir: Annotated[Path, typer.Option()] = _DATA_DIR,
) -> None:
    """Run gold-layer DQ checks and print summary."""
    from powerdp.spark.session import get_spark
    from powerdp.dq.rules import run_all
    from powerdp.dq.quarantine import quarantine_summary

    run = _run_id()
    spark = get_spark()
    gold_path = str(data_dir / "gold" / "fact_state_daily_power")
    dq_path = str(data_dir / "audit" / "dq_results")
    quarantine_path = str(data_dir / "silver" / "quarantine")

    run_all(spark, gold_path, dq_path, run)
    quarantine_summary(spark, quarantine_path)

    spark.stop()


# ── agent ─────────────────────────────────────────────────────────────────────

@app.command()
def agent(
    data_dir: Annotated[Path, typer.Option()] = _DATA_DIR,
) -> None:
    """Interactive Q&A agent over the gold dataset."""
    from powerdp.agent.run import run_agent
    run_agent(data_dir)


if __name__ == "__main__":
    app()
