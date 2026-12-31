"""Private, read-only Melinka catalogue, customer checks and invoiced purchases."""

from datetime import date
from decimal import Decimal
import json
import re
from threading import Lock
from time import monotonic, time

import httpx


URL = "https://api.quillotana.cl/api/chat/melinka/catalog"
CUSTOMER_URL = "https://api.quillotana.cl/api/chat/melinka/customer"
OPPORTUNITIES_URL = "https://api.quillotana.cl/api/chat/melinka/opportunities"
VOLUME_URL = "https://api.quillotana.cl/api/chat/melinka/volume"
HISTORY_URL = "https://api.quillotana.cl/api/chat/melinka/history"
SCOPE = {"company_id": 3, "price_list_id": 16, "office_id": 1}
FIELDS = {"id", "name", "type", "barcode", "price", "stock", "sec", "step", "price_at", "stock_at"}
MAX_BYTES = 8 * 1024 * 1024
MAX_CUSTOMER_BYTES = 1024
MAX_HISTORY_BYTES = 2 * 1024 * 1024
CACHE_SECONDS = 30
SNAPSHOT_SECONDS = 60
AGES = (("price", 24 * 3600), ("stock", 2 * 3600))
_PHONE = re.compile(r"569[0-9]{8}")


class CatalogError(Exception):
    """Safe for operators. Never include upstream bodies, headers or exception text."""


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError
    return result


def _integer(value, minimum=1):
    return type(value) is int and minimum <= value <= 2**63 - 1


def _lookup_allowed(data, field, pilot_requested):
    """A pilot grant never upgrades the customer to verified."""
    if not isinstance(data, dict) or type(data.get("verified")) is not bool:
        raise ValueError
    if data.keys() == {"verified", field}:
        return data["verified"]
    if (pilot_requested and data.keys() == {"verified", "pilot", field}
            and data["verified"] is False and data["pilot"] is True):
        return True
    raise ValueError


def _validate_history(data, *, pilot_requested=False):
    allowed = _lookup_allowed(data, "purchases", pilot_requested)
    purchases = data["purchases"]
    if not isinstance(purchases, list) or len(purchases) > 3 or (not allowed and purchases):
        raise ValueError
    previous = date.max
    for invoice in purchases:
        if not isinstance(invoice, dict) or invoice.keys() != {"date", "items"}:
            raise ValueError
        issued, items = invoice["date"], invoice["items"]
        if not isinstance(issued, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", issued):
            raise ValueError
        day = date.fromisoformat(issued)
        if day > previous or not isinstance(items, list) or not 1 <= len(items) <= 500:
            raise ValueError
        previous = day
        for item in items:
            if not isinstance(item, dict) or item.keys() != {"name", "quantity"}:
                raise ValueError
            name, quantity = item["name"], item["quantity"]
            if (not isinstance(name, str) or not 1 <= len(name) <= 256
                    or not name.isprintable() or name != name.strip()):
                raise ValueError
            if (not isinstance(quantity, str)
                    or not re.fullmatch(r"(?:0|[1-9][0-9]{0,11})(?:\.[0-9]{1,6})?", quantity)
                    or Decimal(quantity) <= 0):
                raise ValueError
    return data


def _validate(data, now):
    if not isinstance(data, dict) or data.keys() != SCOPE.keys() | {"checked_at", "items"}:
        raise ValueError
    if any(type(data[k]) is not int or data[k] != v for k, v in SCOPE.items()):
        raise ValueError
    checked = data["checked_at"]
    if not _integer(checked) or not 0 <= now - checked <= SNAPSHOT_SECONDS:
        raise ValueError
    if not isinstance(data["items"], list):
        raise ValueError
    seen = set()
    for row in data["items"]:
        if not isinstance(row, dict) or row.keys() != FIELDS:
            raise ValueError
        if not _integer(row["id"]) or row["id"] in seen:
            raise ValueError
        seen.add(row["id"])
        for key in ("name", "type", "barcode"):
            text = row[key]
            if not isinstance(text, str) or len(text) > 1024 or re.search(r"[\x00-\x1f\x7f\ud800-\udfff]", text):
                raise ValueError
        if not row["name"].strip() or not _integer(row["step"]):
            raise ValueError
        if row["sec"] is not None and not _integer(row["sec"]):
            raise ValueError
        if row["stock"] is not None and not _integer(row["stock"], 0):
            raise ValueError
        price = row["price"]
        if price is not None and not (
            isinstance(price, str) and len(price) <= 64
            and re.fullmatch(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?", price) and Decimal(price) > 0
        ):
            raise ValueError
        for field, _ in AGES:
            stamp = row[field + "_at"]
            if stamp is not None and not _integer(stamp, -(2**63)):
                raise ValueError
    return data


def _current(data, now):
    # Re-evaluate each field even on cache hits. An ERP timestamp in the future
    # at snapshot time must never become trusted just because time has elapsed.
    items = []
    for row in data["items"]:
        item = row.copy()
        for field, max_age in AGES:
            stamp = item[field + "_at"]
            if stamp is None or stamp > data["checked_at"] or now - stamp > max_age:
                item[field] = None
        items.append(item)
    return {**data, "items": items}


class Catalog:
    def __init__(self, token: str, *, pilot_phone: str | None = None):
        self._token = token if isinstance(token, str) and re.fullmatch(r"[!-~]{32,}", token) else ""
        self._pilot_phone = pilot_phone if type(pilot_phone) is str and _PHONE.fullmatch(pilot_phone) else None
        self._lock = Lock()
        self._cache = None
        self._expires = 0.0

    @property
    def configured(self):
        return bool(self._token)

    def _fetch(self, *, customer=None, history=False, opportunities=False, volume=None):
        # Keep all destinations fixed. Identifiers go in the POST body only.
        lookup = customer is not None
        if (opportunities or volume is not None) and (lookup or history or (opportunities and volume is not None)):
            raise ValueError
        if opportunities:
            method, url, limit = "GET", OPPORTUNITIES_URL, 1024*1024
        elif volume is not None:
            method, url, limit = "POST", VOLUME_URL, 2048
        elif history:
            if not lookup:
                raise ValueError
            method, url, limit = "POST", HISTORY_URL, MAX_HISTORY_BYTES
        elif lookup:
            method, url, limit = "POST", CUSTOMER_URL, MAX_CUSTOMER_BYTES
        else:
            method, url, limit = "GET", URL, MAX_BYTES
        headers = {
            "X-Quillotana-Chat-Key": self._token, "Accept": "application/json",
            "Accept-Encoding": "identity", "Cache-Control": "no-cache, no-store",
        }
        if lookup and self._pilot_phone and customer["phone"] == self._pilot_phone:
            headers["X-Quillotana-Pilot"] = "rut"
        with httpx.stream(method, url, headers=headers, json=volume if volume is not None else customer,
                          timeout=httpx.Timeout(12, connect=4),
                          trust_env=False, follow_redirects=False) as reply:
            mime = reply.headers.get("content-type", "").partition(";")[0].strip().lower()
            if reply.status_code == 403:
                raise CatalogError("ERP 403. Revisa que CHAT_ERP_TOKEN sea idéntico en la API y el chat.")
            if reply.status_code == 404:
                if opportunities:
                    raise CatalogError("ERP 404. Revisa el despliegue de la API de oportunidades de Melinka.")
                if history:
                    raise CatalogError("ERP 404. Comprueba que la API incluya el historial de compras.")
                if lookup:
                    raise CatalogError("ERP 404. Comprueba que la API incluya la verificación de clientes.")
                raise CatalogError("ERP 404. Comprueba el despliegue de la API con el catálogo de Melinka.")
            if reply.status_code == 503:
                if history:
                    raise CatalogError("ERP 503. El historial de compras no está disponible.")
                if lookup:
                    raise CatalogError("ERP 503. La verificación de clientes no está disponible.")
                raise CatalogError("ERP 503. Revisa la lista Melinka, la oficina y la conexión de la API.")
            if reply.status_code != 200 or mime != "application/json":
                raise ValueError
            if reply.headers.get("content-encoding", "identity").lower() not in ("identity", "gzip", "deflate"):
                raise ValueError
            if not 0 <= int(reply.headers.get("content-length", "0")) <= limit:
                raise ValueError
            body = bytearray()
            for chunk in reply.iter_bytes(chunk_size=min(65536, limit)):
                if len(body) + len(chunk) > limit:
                    raise ValueError
                body.extend(chunk)
        return json.loads(body.decode("utf-8"), object_pairs_hook=_unique)

    def opportunities(self):
        if not self.configured:
            raise CatalogError("Configura CHAT_ERP_TOKEN para consultar oportunidades.")
        try:
            return self._fetch(opportunities=True)
        except (httpx.HTTPError, OSError, ValueError, RecursionError):
            raise CatalogError("No pude consultar las oportunidades de Melinka.") from None

    def volume(self, lines):
        if not self.configured:
            return {"available": False}
        try:
            return self._fetch(volume={"lines": lines})
        except (httpx.HTTPError, OSError, ValueError, RecursionError, CatalogError):
            # A missing optional policy must not block list price quotes.
            return {"available": False}

    def _identifiers(self, rut, phone):
        if not self.configured:
            raise CatalogError("Configura CHAT_ERP_TOKEN en el chat con al menos 32 caracteres.")
        if (not isinstance(rut, str) or not re.fullmatch(r"[1-9][0-9]{0,7}-[0-9K]", rut)
                or type(phone) is not str or not _PHONE.fullmatch(phone)):
            raise CatalogError("Revisa el formato del RUT y del teléfono.")
        return {"rut": rut, "phone": phone}

    def history(self, rut: str, phone: str) -> dict:
        """Reverify the pair in the same request that reads invoices. Never cache the response."""
        identifiers = self._identifiers(rut, phone)
        try:
            data = self._fetch(customer=identifiers, history=True)
            return _validate_history(data, pilot_requested=phone == self._pilot_phone)
        except (httpx.HTTPError, OSError, ValueError, RecursionError):
            raise CatalogError("No se pudo verificar el historial de compras en el ERP.") from None

    def customer(self, rut: str, phone: str) -> dict:
        """Verify this exact RUT/phone pair without persisting or reusing the result."""
        identifiers = self._identifiers(rut, phone)
        try:
            data = self._fetch(customer=identifiers)
            allowed = _lookup_allowed(data, "variants", phone == self._pilot_phone)
            ids = data["variants"]
            if (not isinstance(ids, list) or len(ids) > 3
                    or (not allowed and ids) or not all(_integer(i) for i in ids)
                    or len(set(ids)) != len(ids)):
                raise ValueError
            return data
        except (httpx.HTTPError, OSError, ValueError, RecursionError):
            raise CatalogError("No se pudo verificar al cliente en el ERP. Intenta nuevamente.") from None

    def load(self, *, fresh=False):
        if not self.configured:
            raise CatalogError("Configura CHAT_ERP_TOKEN en el chat con al menos 32 caracteres.")
        with self._lock:
            now = int(time())
            if (not fresh and self._cache is not None and monotonic() < self._expires
                    and 0 <= now - self._cache["checked_at"] <= SNAPSHOT_SECONDS):
                return _current(self._cache, now)
            self._cache = None
            try:
                data = self._fetch()
                now = int(time())
                self._cache = _validate(data, now)
            except (httpx.HTTPError, OSError, ValueError, RecursionError):
                raise CatalogError("No se pudo verificar el catálogo de Melinka. Intenta nuevamente.") from None
            self._expires = monotonic() + CACHE_SECONDS
            return _current(self._cache, now)
