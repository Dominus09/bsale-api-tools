"""Read-only GitHub inventory: one complete tree, no request per product."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
import re
import threading
import time

from fastapi import HTTPException
import requests
from backend.services import product_photo_service as photos

CACHE_SECONDS = 300
ERROR_BACKOFF_SECONDS = 30
_FILE = re.compile(r"public/products/([A-Za-z0-9_-]{1,80})\.webp")
_LOCK = threading.Lock()


@dataclass(frozen=True)
class PhotoInventory:
    barcodes: frozenset[str]
    tree_sha: str
    checked_at: str
    stale: bool = False

    def status(self) -> dict:
        return {"available": True, "checked_at": self.checked_at,
                "file_count": len(self.barcodes), "source": "github_webp",
                "tree_sha": self.tree_sha, "stale": self.stale}


_cached: PhotoInventory | None = None
_valid_until = 0.0
_failed_until = 0.0


def parse_tree(payload: dict) -> PhotoInventory:
    if (payload.get("truncated") is not False
            or not isinstance(payload.get("tree"), list)
            or not isinstance(payload.get("sha"), str)
            or not re.fullmatch(r"[a-f0-9]{40}", payload["sha"])):
        raise HTTPException(503, "Inventario de fotografías incompleto. No se puede filtrar con seguridad.")
    entries = payload["tree"]
    if not all(isinstance(entry, dict) for entry in entries):
        raise HTTPException(503, "Inventario de fotografías no válido.")
    if not any(e.get("path") == photos.PREFIX and e.get("type") == "tree" for e in entries):
        raise HTTPException(503, "No se encontró la carpeta de fotografías del catálogo.")
    barcodes = set()
    for entry in entries:
        path = entry.get("path")
        match = _FILE.fullmatch(path) if isinstance(path, str) else None
        if match and entry.get("type") == "blob" and entry.get("mode") in {"100644", "100755"}:
            if not isinstance(entry.get("size"), int) or entry["size"] <= 0:
                raise HTTPException(503, "Inventario contiene un archivo de foto vacío o no verificable.")
            barcodes.add(match.group(1))
    return PhotoInventory(frozenset(barcodes), payload["sha"],
                          datetime.now(timezone.utc).isoformat())


def _fetch() -> PhotoInventory:
    try:
        response = requests.get(
            f"https://api.github.com/repos/{photos.REPO}/git/trees/{photos.BRANCH}",
            params={"recursive": "1"},
            headers=photos._headers(), timeout=(4, 12), allow_redirects=False,
        )
        if response.status_code != 200:
            raise HTTPException(503, "No se pudo comprobar el inventario de fotos en GitHub.")
        return parse_tree(photos._json(response))
    except requests.RequestException:
        raise HTTPException(503, "No se pudo conectar con GitHub para verificar las fotos.") from None


_pending: threading.Event | None = None
MAX_AGE_SECONDS = 3600
COLD_WAIT_SECONDS = 1.0


def _refresh(done: threading.Event) -> None:
    global _cached, _valid_until, _failed_until, _pending
    snapshot = None
    try:
        snapshot = _fetch()
    except HTTPException:
        pass
    finally:
        with _LOCK:
            # A publication may have invalidated this fetch while it was in flight.
            if _pending is done:
                if snapshot is not None:
                    _cached = snapshot
                    _valid_until = time.monotonic() + CACHE_SECONDS
                    _failed_until = 0
                else:
                    _failed_until = time.monotonic() + ERROR_BACKOFF_SECONDS
                _pending = None
            done.set()


def get_inventory(*, allow_stale=False) -> PhotoInventory:
    global _pending
    with _LOCK:
        now = time.monotonic()
        if _cached is not None and now < _valid_until:
            return _cached
        if _pending is None and now >= _failed_until:
            done = threading.Event()
            _pending = done
            try:
                threading.Thread(target=_refresh, args=(done,), daemon=True).start()
            except RuntimeError:
                _pending = None
        pending = _pending
        if allow_stale and _cached is not None and now < _valid_until - CACHE_SECONDS + MAX_AGE_SECONDS:
            return replace(_cached, stale=True)
    if pending is not None:
        pending.wait(COLD_WAIT_SECONDS)
    with _LOCK:
        if _cached is not None and time.monotonic() < _valid_until:
            return _cached
    raise HTTPException(503, "Inventario de fotos no disponible. Vuelve a consultar en unos segundos.")


def invalidate_inventory() -> None:
    global _cached, _valid_until, _failed_until, _pending
    with _LOCK:
        _cached = None
        _valid_until = 0
        _failed_until = 0
        if _pending is not None:
            _pending.set()
            _pending = None
