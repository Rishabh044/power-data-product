"""NLDC Daily PSP acquisition — Grid-India listing API → CDN download."""

from __future__ import annotations

import re
from datetime import date, datetime
from pathlib import Path

from powerdp.acquire.http import download_file, post_json
from powerdp.config import NLDCConfig, get_settings
from powerdp.models import FileManifestRow


def _financial_year(d: date) -> str:
    """Return '2026-27' for any date in that financial year (Apr→Mar)."""
    if d.month >= 4:
        return f"{d.year}-{str(d.year + 1)[-2:]}"
    return f"{d.year - 1}-{str(d.year)[-2:]}"


def _listing_payload(cfg: NLDCConfig, d: date) -> dict[str, str]:
    tpl = cfg.listing_payload_template.copy()
    return {k: v.format(financial_year=_financial_year(d)) for k, v in tpl.items()}


def fetch_listing(cfg: NLDCConfig, d: date) -> tuple[list[dict[str, object]], str | None]:
    """
    POST the listing API for the financial year containing d.
    Returns (file_entries, error_or_None).  Each entry has at least:
      FilePath, ReportTitle, PublishedDate (or similar keys — verify on Day 1).
    """
    payload = _listing_payload(cfg, d)
    data, status, err = post_json(cfg.listing_url, payload)
    if err:
        return [], err
    # API returns a list directly or wraps in a key — handle both shapes
    entries: list[dict[str, object]]
    if isinstance(data, list):
        entries = data  # type: ignore[assignment]
    elif isinstance(data, dict):
        # Try common wrapper keys
        for key in ("data", "files", "reports", "result"):
            if key in data and isinstance(data[key], list):
                entries = data[key]  # type: ignore[assignment]
                break
        else:
            return [], f"unexpected_listing_shape:{list(data.keys())}"
    else:
        return [], f"unexpected_listing_type:{type(data)}"
    return entries, None


def _extract_data_date(entry: dict[str, object]) -> date | None:
    """
    Derive the data date from an entry.  Grid-India listing uses
    'ReportTitle' (e.g. '09.10.26_NLDC_PSP_968') or a 'Date' field.
    Data date = printed date − 1 day.
    """
    # Try a date field first
    for key in ("Date", "ReportDate", "date", "report_date"):
        raw = entry.get(key)
        if isinstance(raw, str) and raw.strip():
            try:
                # Accept DD.MM.YY or DD.MM.YYYY
                parts = raw.strip().split(".")
                if len(parts) == 3:
                    d, m, y = int(parts[0]), int(parts[1]), int(parts[2])
                    if y < 100:
                        y += 2000
                    from datetime import timedelta
                    return date(y, m, d) - timedelta(days=1)
            except (ValueError, TypeError):
                pass

    # Fall back to parsing the filename in FilePath or ReportTitle
    for key in ("FilePath", "ReportTitle", "Title", "FileName"):
        raw = entry.get(key)
        if not isinstance(raw, str):
            continue
        # Pattern: DD.MM.YY or DD.MM.YYYY at the start of the basename
        m = re.search(r"(\d{2})\.(\d{2})\.(\d{2,4})", raw)
        if m:
            d_num, mo, yr = int(m.group(1)), int(m.group(2)), int(m.group(3))
            if yr < 100:
                yr += 2000
            try:
                from datetime import timedelta
                return date(yr, mo, d_num) - timedelta(days=1)
            except ValueError:
                pass
    return None


def filter_entries_for_dates(
    entries: list[dict[str, object]],
    target_dates: set[date],
) -> dict[date, list[dict[str, object]]]:
    """
    Group listing entries by their data_date, keeping only target_dates.
    Multiple entries for the same date = revisions; keep all, rank later.
    """
    grouped: dict[date, list[dict[str, object]]] = {}
    for entry in entries:
        d = _extract_data_date(entry)
        if d is not None and d in target_dates:
            grouped.setdefault(d, []).append(entry)
    return grouped


def download_for_date(
    cfg: NLDCConfig,
    data_date: date,
    entries: list[dict[str, object]],
    dest_dir: Path,
    run_id: str,
) -> list[FileManifestRow]:
    """
    Download all entries for a single data_date.
    Returns one FileManifestRow per attempt (including failures).
    """
    rows: list[FileManifestRow] = []
    retrieved_at = datetime.utcnow()

    # Sort by upload time if available to establish version_rank
    def sort_key(e: dict[str, object]) -> str:
        return str(e.get("PublishedDate", e.get("published_date", e.get("UploadedAt", ""))))

    sorted_entries = sorted(entries, key=sort_key)

    for rank, entry in enumerate(sorted_entries, start=1):
        file_path = str(entry.get("FilePath", ""))
        if not file_path:
            continue
        url = f"{cfg.cdn_base_url.rstrip('/')}/{file_path.lstrip('/')}"

        # Determine extension from path
        ext = Path(file_path).suffix.lower() or ".xls"
        dest = dest_dir / cfg.source_code / str(data_date) / f"v{rank}{ext}"

        file_id, status, error = download_file(url, dest)

        rows.append(
            FileManifestRow(
                file_id=file_id or f"FAILED_{url}",
                source_code=cfg.source_code,
                url=url,
                local_path=str(dest),
                http_status=status,
                bytes_=dest.stat().st_size if dest.exists() else None,
                retrieved_at_utc=retrieved_at,
                listing_published_at=None,  # TODO: parse from entry if available
                data_date=data_date if not error else None,
                version_rank=rank,
                error=error,
            )
        )
    return rows


def ingest_date_range(
    target_dates: set[date],
    dest_dir: Path,
    run_id: str,
) -> list[FileManifestRow]:
    """Main entry point: discover and download all NLDC files for target_dates."""
    cfg = next(
        s for s in get_settings().sources.values()
        if s.source_code == "NLDC"
    )
    assert isinstance(cfg, NLDCConfig)

    # We need listings per financial year (target_dates may span a year boundary)
    fy_dates: dict[str, set[date]] = {}
    for d in target_dates:
        fy = _financial_year(d)
        fy_dates.setdefault(fy, set()).add(d)

    all_rows: list[FileManifestRow] = []

    for fy, dates in fy_dates.items():
        # Use any date in the FY for the payload
        sample_date = next(iter(dates))
        entries, err = fetch_listing(cfg, sample_date)
        if err:
            # Record a manifest row per missing date so gaps are explicit
            for d in dates:
                all_rows.append(
                    FileManifestRow(
                        file_id=f"LISTING_FAILED_{fy}",
                        source_code="NLDC",
                        url=cfg.listing_url,
                        local_path="",
                        http_status=None,
                        retrieved_at_utc=datetime.utcnow(),
                        data_date=None,
                        version_rank=0,
                        error=f"listing_failed:{err}",
                    )
                )
            continue

        grouped = filter_entries_for_dates(entries, dates)

        for d in dates:
            if d not in grouped:
                # Explicit gap — no listing entry for this date
                all_rows.append(
                    FileManifestRow(
                        file_id=f"NO_LISTING_{d}",
                        source_code="NLDC",
                        url=cfg.listing_url,
                        local_path="",
                        http_status=None,
                        retrieved_at_utc=datetime.utcnow(),
                        data_date=d,
                        version_rank=0,
                        error="no_listing_entry",
                    )
                )
            else:
                rows = download_for_date(cfg, d, grouped[d], dest_dir, run_id)
                all_rows.extend(rows)

    return all_rows
