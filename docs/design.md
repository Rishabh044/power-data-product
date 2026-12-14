# Design — Daily State-Level Power Data Product

## Problem

Build a trustworthy daily dataset of electricity required, supplied and shortfall for
Maharashtra, Punjab and Kerala over 9–15 October 2026.

## Source selection

### Why NLDC as primary

The NLDC Daily PSP report (Grid-India) is the only official national product that:
- Publishes all states in one consistent table every day
- Has been machine-readable XLS since 2023
- Is authoritative (issued by the national grid operator)

**Key limitation:** NLDC does not report "Energy Requirement" directly. It is derived
as `energy_supplied + energy_shortage`. This is documented on every row via
`is_requirement_derived = true`.

### Why RLDC as cross-check

Each in-scope state belongs to a different power region:
- Maharashtra → Western Region → WRLDC
- Punjab → Northern Region → NRLDC
- Kerala → Southern Region → SRLDC

This gives a genuinely independent daily cross-check at the same granularity, covering
all three states. WRLDC reports are known to carry an explicit "Energy Requirement"
column, which can directly validate the NLDC derivation assumption.

**Risk:** SRLDC implemented IP whitelisting (per SRPC 243rd OCC, October 2026).
Automated access may be blocked; Kerala cross-check data may be absent.

### Why not CEA Monthly PSP

The CEA monthly PSP was removed from the design because:
- Monthly granularity cannot validate individual days
- PDF-only format requires extraction overhead
- The RLDC daily PSP provides a better (daily, same-granularity) cross-check

### Why not MSLDC

Maharashtra SLDC was considered but dropped in favour of WRLDC because:
- WRLDC covers the entire Western Region (consistent with NLDC boundaries)
- WRLDC may carry an explicit requirement column
- Using region-matched RLDCs gives uniform cross-check logic across all three states

## Stack choices

| Choice | Rationale |
|---|---|
| PySpark 4.x + Delta Lake | Stated preference; same code scales to cluster without change |
| Delta Lake (not Iceberg) | `configure_spark_with_delta_pip` works locally without a catalog; MERGE + time travel built-in |
| Pydantic v2 + mypy strict | Catch schema errors before Spark runs; row contracts documented in code |
| Pandera for PySpark | Collects all errors into `df.pandera.errors` rather than raising; enables quarantine pattern |
| httpx + tenacity | Polite rate limiting, exponential backoff, 5-attempt retry |
| Typer CLI | Explicit, rerunnable pipeline steps; `make all` chains them |
| DuckDB for agent | Read-only, embedded, fast for 21-row gold table; no server needed |
| **No Kafka** | Daily file cadence (median 10.6h lag). No event stream. `Trigger.AvailableNow` offered as opt-in for future 15-min TimeSeries feed. |

## Pipeline design

```
samples/v1/        ←── live fetch (or committed for offline)
     │
     ▼
bronze/raw_files/  immutable bytes, SHA-256 keyed
bronze.file_manifest (Delta) — one row per fetch, version_rank window
bronze.raw_rows    (Delta) — verbatim extracted strings
     │
     ▼ silver.py: type cast, alias resolution, source_version, Pandera DQ
     │
silver.state_daily_observation (Delta)
silver.quarantine  (Delta)  ←── failing rows, never deleted
     │
     ▼ gold.py: source priority, derived fields, cross-source delta, SCD2 MERGE
     │
gold.fact_state_daily_power (Delta) — SCD2, is_current, valid_from/to
audit.dq_results   (Delta)
```

## Bitemporal design

- `data_date` = valid time (the day the measurement covers)
- `valid_from_ts` / `valid_to_ts` = knowledge time (when the pipeline learned a value)
- `is_current` = true for the latest version of each (state, data_date)

This answers "what did we believe about Punjab on 12 October as of 20 October?"
independently of Delta time travel (which depends on file retention settings).

## SCD2 correction demo

1. Build from `samples/v1/` → rerun → assert zero delta (`numTargetRowsUpdated=0`).
2. Drop `samples/v2_corrections/<revised_file>.xls` into landing folder.
3. Rerun → show expired + new current row, `VERSION AS OF` for the old value.

## Trade-offs accepted

- Spark startup adds several seconds for 21 rows. Parsers stay in plain Python;
  DuckDB provides a fast read path for the agent.
- Derived requirement is an assumption. If WRLDC's requirement column is available,
  `rldc_energy_requirement_mu` on the gold row validates it.
- SRLDC access risk means Kerala may have no RLDC cross-check. Documented as a gap.
