"""Reading a station/day entry from the source directory.

Both the collection worker and the arrival monitor read the same directory.
Keeping the parsing in one place means "present / not found / unavailable /
malformed" is interpreted identically by both.
"""

from __future__ import annotations

import httpx

from .models import CatalogEntry


class DirectoryNotFound(Exception):
    """The directory has no entry for this station/day (HTTP 404)."""


class DirectoryUnavailable(Exception):
    """Timeout, network error or 5xx: the directory cannot be consulted now."""


class DirectoryMalformed(Exception):
    """The directory answered but its payload cannot be trusted."""


async def read_directory(
    client: httpx.AsyncClient,
    source_base_url: str,
    station: str,
    date: str,
    *,
    timeout: float | httpx.Timeout | None = None,
) -> CatalogEntry:
    url = f"{source_base_url}/directory/{station}/{date}"
    try:
        response = await client.get(url, timeout=timeout)
    except httpx.TimeoutException as exc:
        raise DirectoryUnavailable(
            f"directory request timed out: {type(exc).__name__}: {exc}"
        ) from exc
    except httpx.HTTPError as exc:
        raise DirectoryUnavailable(
            f"directory request failed: {type(exc).__name__}: {exc}"
        ) from exc

    if response.status_code == 404:
        raise DirectoryNotFound("directory entry not found (404)")
    if response.status_code != 200:
        raise DirectoryUnavailable(f"directory returned HTTP {response.status_code}")

    try:
        payload = response.json()
        entries = payload["entries"]
        if not isinstance(entries, list) or not entries:
            raise ValueError("empty entries")
        raw = next(
            (e for e in entries if str(e.get("name", "")).endswith(".tar.gz")),
            entries[0],
        )
        entry = CatalogEntry(
            station=station,
            date=date,
            url=raw.get("url") or f"/packages/{station}/{date}.tar.gz",
            size=int(raw["size"]),
            sha256=raw["sha256"],
            etag=raw["etag"],
            revision=payload.get("revision") or raw.get("revision"),
            updated_at=payload.get("updated_at"),
        )
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise DirectoryMalformed(f"malformed directory entry: {exc}") from exc
    if entry.size < 0:
        raise DirectoryMalformed("directory reports negative size")
    return entry


def absolute_url(source_base_url: str, url: str) -> str:
    if url.startswith(("http://", "https://")):
        return url
    return f"{source_base_url}/{url.lstrip('/')}"
