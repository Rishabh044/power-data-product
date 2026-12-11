"""Shared HTTP client — retries, SHA-256 hashing, magic-byte validation."""

from __future__ import annotations

import hashlib
import time
from pathlib import Path
from typing import Final

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

# Magic bytes for supported file types
_MAGIC: Final[dict[str, bytes]] = {
    "xls": b"\xd0\xcf\x11\xe0",        # Compound Document (OLE2)
    "xlsx": b"PK\x03\x04",             # ZIP (OOXML)
    "pdf": b"%PDF",
}

_RATE_LIMIT_SECONDS: Final[float] = 1.0  # polite: 1 req/s
_last_request_ts: float = 0.0


def _polite_sleep() -> None:
    global _last_request_ts
    elapsed = time.monotonic() - _last_request_ts
    if elapsed < _RATE_LIMIT_SECONDS:
        time.sleep(_RATE_LIMIT_SECONDS - elapsed)
    _last_request_ts = time.monotonic()


def sha256_of_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_of_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def detect_format(data: bytes) -> str | None:
    """Return 'xls', 'xlsx', 'pdf', or None if unrecognised."""
    for fmt, magic in _MAGIC.items():
        if data[: len(magic)] == magic:
            return fmt
    return None


def is_valid_file(data: bytes, min_bytes: int = 2048) -> tuple[bool, str]:
    """Return (ok, reason). Rejects HTML error pages and tiny responses."""
    if len(data) < min_bytes:
        return False, f"too_small ({len(data)} bytes)"
    if data[:5] in (b"<!DOC", b"<html", b"<HTML"):
        return False, "html_response"
    fmt = detect_format(data)
    if fmt is None:
        return False, "unrecognised_magic"
    return True, fmt


@retry(
    retry=retry_if_exception_type((httpx.TransportError, httpx.TimeoutException)),
    wait=wait_exponential(multiplier=1, min=2, max=60),
    stop=stop_after_attempt(5),
    reraise=True,
)
def _fetch_with_retry(client: httpx.Client, url: str, **kwargs: object) -> httpx.Response:
    _polite_sleep()
    response = client.get(url, follow_redirects=True, timeout=60, **kwargs)  # type: ignore[arg-type]
    response.raise_for_status()
    return response


def download_file(
    url: str,
    dest: Path,
    headers: dict[str, str] | None = None,
) -> tuple[str, int, str | None]:
    """
    Download url → dest.  Returns (sha256, http_status, error_or_None).
    On failure writes nothing; returns (empty_str, status, error_message).
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        with httpx.Client(headers=headers or {}) as client:
            resp = _fetch_with_retry(client, url)
        data = resp.content
        ok, reason = is_valid_file(data)
        if not ok:
            return "", resp.status_code, f"invalid_file:{reason}"
        file_id = sha256_of_bytes(data)
        dest.write_bytes(data)
        return file_id, resp.status_code, None
    except httpx.HTTPStatusError as exc:
        return "", exc.response.status_code, f"http_{exc.response.status_code}"
    except Exception as exc:
        return "", 0, str(exc)


def post_json(url: str, payload: dict[str, object]) -> tuple[dict[str, object], int, str | None]:
    """POST JSON payload; returns (parsed_json, status, error_or_None)."""
    _polite_sleep()
    try:
        with httpx.Client() as client:
            resp = client.post(url, json=payload, timeout=30)
        resp.raise_for_status()
        return resp.json(), resp.status_code, None
    except httpx.HTTPStatusError as exc:
        return {}, exc.response.status_code, f"http_{exc.response.status_code}"
    except Exception as exc:
        return {}, 0, str(exc)
