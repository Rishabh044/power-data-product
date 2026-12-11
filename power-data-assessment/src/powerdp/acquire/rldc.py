"""RLDC Daily PSP acquisition — WRLDC, NRLDC, SRLDC portals."""

from __future__ import annotations

import re
from datetime import date, datetime
from pathlib import Path

import httpx

from powerdp.acquire.http import download_file, _polite_sleep
from powerdp.config import RLDCConfig, get_settings
from powerdp.models import FileManifestRow


# ── URL discovery per RLDC ────────────────────────────────────────────────────

def _discover_wrldc(cfg: RLDCConfig, d: date) -> list[str]:
    """
    Scrape WRLDC portal for the daily PSP link for date d.
    URL pattern to be confirmed on Day 1 — this is a best-effort HTML scrape.
    """
    _polite_sleep()
    try:
        resp = httpx.get(cfg.portal_url, timeout=30, follow_redirects=True)
        resp.raise_for_status()
        # Look for links containing the date string in DD-MM-YYYY or similar
        date_patterns = [
            d.strftime("%d-%m-%Y"),
            d.strftime("%d/%m/%Y"),
            d.strftime("%d.%m.%Y"),
            d.strftime("%Y-%m-%d"),
        ]
        urls: list[str] = []
        for pat in date_patterns:
            matches = re.findall(r'href=["\']([^"\']+' + re.escape(pat) + r'[^"\']*)["\']', resp.text)
            urls.extend(matches)
        # Resolve relative URLs
        base = cfg.portal_url.rstrip("/")
        return [u if u.startswith("http") else f"{base}/{u.lstrip('/')}" for u in urls]
    except Exception:
        return []


def _discover_nrldc(cfg: RLDCConfig, d: date) -> list[str]:
    """Scrape NRLDC portal — URL pattern to be confirmed on Day 1."""
    _polite_sleep()
    try:
        resp = httpx.get(cfg.portal_url, timeout=30, follow_redirects=True)
        resp.raise_for_status()
        date_str = d.strftime("%d-%m-%Y")
        matches = re.findall(r'href=["\']([^"\']*(?:psp|PSP|daily)[^"\']*)["\']', resp.text)
        base = cfg.portal_url.rstrip("/")
        return [u if u.startswith("http") else f"{base}/{u.lstrip('/')}" for u in matches]
    except Exception:
        return []


def _discover_srldc(cfg: RLDCConfig, d: date) -> list[str]:
    """
    SRLDC — IP-whitelist risk.  Attempt access; return empty list on failure.
    The calling code records this as an UNAVAILABLE gap.
    """
    _polite_sleep()
    try:
        url = f"{cfg.portal_url.rstrip('/')}"
        resp = httpx.get(url, timeout=15, follow_redirects=True)
        if resp.status_code in (403, 401, 503):
            return []
        resp.raise_for_status()
        date_str = d.strftime("%d-%m-%Y")
        matches = re.findall(r'href=["\']([^"\']+)["\']', resp.text)
        return [u for u in matches if any(kw in u.lower() for kw in ("psp", "daily", "power"))]
    except Exception:
        return []


_DISCOVERY: dict[str, object] = {
    "WRLDC": _discover_wrldc,
    "NRLDC": _discover_nrldc,
    "SRLDC": _discover_srldc,
}


# ── Main ingest ───────────────────────────────────────────────────────────────

def ingest_date_range(
    source_code: str,
    target_dates: set[date],
    dest_dir: Path,
    run_id: str,
) -> list[FileManifestRow]:
    """Download RLDC daily PSP files for target_dates. Gaps are explicit rows."""
    cfg_raw = get_settings().sources.get(source_code)
    if cfg_raw is None or not isinstance(cfg_raw, RLDCConfig):
        raise ValueError(f"Unknown RLDC source: {source_code}")
    cfg: RLDCConfig = cfg_raw

    discover = _DISCOVERY.get(source_code)
    if discover is None:
        raise ValueError(f"No discovery function for {source_code}")

    rows: list[FileManifestRow] = []

    for d in sorted(target_dates):
        retrieved_at = datetime.utcnow()
        candidate_urls: list[str] = discover(cfg, d)  # type: ignore[call-arg,arg-type]

        if not candidate_urls:
            rows.append(
                FileManifestRow(
                    file_id=f"NO_URL_{source_code}_{d}",
                    source_code=source_code,
                    url=cfg.portal_url,
                    local_path="",
                    http_status=None,
                    retrieved_at_utc=retrieved_at,
                    data_date=d,
                    version_rank=0,
                    error="no_url_discovered",
                )
            )
            continue

        for rank, url in enumerate(candidate_urls[:3], start=1):  # cap at 3 per date
            ext = Path(url).suffix.lower() or ".pdf"
            dest = dest_dir / source_code / str(d) / f"v{rank}{ext}"
            file_id, status, error = download_file(url, dest)

            rows.append(
                FileManifestRow(
                    file_id=file_id or f"FAILED_{url}",
                    source_code=source_code,
                    url=url,
                    local_path=str(dest) if not error else "",
                    http_status=status,
                    bytes_=dest.stat().st_size if dest.exists() else None,
                    retrieved_at_utc=retrieved_at,
                    data_date=d if not error else None,
                    version_rank=rank,
                    error=error,
                )
            )
            if not error:
                break  # first successful download is enough

    return rows
