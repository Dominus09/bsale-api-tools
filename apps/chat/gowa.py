"""Small, synchronous, single-device adapter for GOWA v10.11.

The caller supplies a phone from its server-side allowlist and the timestamp
when the contact was enabled. There is no discovery or history-sync endpoint.
"""

import ipaddress
import re
from datetime import datetime, timezone
from urllib.parse import quote, urlsplit

import httpx


class GowaError(Exception):
    """A display-safe error. Never propagate upstream bodies, headers or URLs."""

    def __init__(self, message: str, status_code: int | None = None):
        self.status_code = status_code
        super().__init__(message)


def _private_host(host: str) -> bool:
    try:
        address = ipaddress.ip_address(host)
        return address.is_private and not address.is_unspecified and not address.is_link_local
    except ValueError:
        # Coolify's generated Docker hostnames have a single label.
        return bool(re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]*", host))


def _base(url: str) -> str:
    try:
        parts = urlsplit(url)
        host = parts.hostname or ""
        valid = (
            host and parts.username is None and not parts.query and not parts.fragment
            and parts.path in ("", "/") and parts.port != 0
            and (parts.scheme == "https" or (parts.scheme == "http" and _private_host(host)))
        )
        if valid and not any(c.isspace() or c == "\\" for c in url):
            return url.rstrip("/")
    except ValueError:
        pass
    raise GowaError("Usa HTTPS o la dirección HTTP privada del contenedor GOWA.")


def _jid(phone: str) -> str:
    if not isinstance(phone, str) or not re.fullmatch(r"569[0-9]{8}", phone):
        raise GowaError("El teléfono debe tener formato 569XXXXXXXX.")
    return phone + "@s.whatsapp.net"


def _valid_id(value) -> bool:
    return isinstance(value, str) and bool(value.strip()) and len(value) <= 255


def _text(row, jid: str, since: int) -> dict | None:
    if not isinstance(row, dict) or row.get("chat_jid") != jid:
        return None
    outgoing = row.get("is_from_me")
    if not isinstance(outgoing, bool) or (not outgoing and row.get("sender_jid") != jid):
        return None
    if row.get("media_type") not in (None, "", "text") or not _valid_id(row.get("id")):
        return None
    body = row.get("content")
    stamp = row.get("timestamp")
    if not isinstance(body, str) or not body.strip() or not isinstance(stamp, str):
        return None
    try:
        parsed = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.timestamp() < since:
            return None
        ts = int(parsed.timestamp())
    except (ValueError, OverflowError, OSError):
        return None
    return {"id": row["id"], "body": body, "outgoing": outgoing, "ts": ts}


class Gowa:
    def __init__(self, base_url: str, device: str, auth: str, device_key: str = ""):
        if not device.strip() or any(ord(c) < 32 or ord(c) == 127 for c in device):
            raise GowaError("Falta configurar el dispositivo GOWA.")
        headers = {"X-Device-Id": quote(device, safe=" "), "Accept": "application/json"}
        basic = None
        if device_key:
            if not re.fullmatch(r"[!-~]+", device_key):
                raise GowaError("Revisa la clave del dispositivo GOWA.")
            headers["Authorization"] = f"Bearer {device_key}"
        else:
            user, _, password = auth.partition(":")
            if not user.strip() or not password.strip():
                raise GowaError("Revisa el usuario y la contraseña de GOWA.")
            basic = httpx.BasicAuth(user, password)
        try:
            self._client = httpx.Client(
                base_url=_base(base_url), headers=headers, auth=basic, trust_env=False,
                follow_redirects=False, timeout=httpx.Timeout(15.0, connect=4.0),
            )
        except (ValueError, httpx.InvalidURL):
            raise GowaError("Configuración de GOWA inválida.") from None

    def close(self) -> None:
        self._client.close()

    def _request(self, method: str, path: str, **kwargs) -> dict:
        try:
            response = self._client.request(method, path, **kwargs)
        except httpx.RequestError:
            raise GowaError("No se pudo contactar con GOWA.") from None
        status = response.status_code
        if status != 200:
            raise GowaError(f"GOWA HTTP {status}.", status)
        try:
            data = response.json()
        except (ValueError, RecursionError):
            raise GowaError("GOWA no devolvió JSON.", status) from None
        if (not isinstance(data, dict) or data.get("code") != "SUCCESS"
                or not isinstance(data.get("results"), dict)):
            raise GowaError("GOWA no confirmó la operación.", status)
        return data["results"]

    def messages(self, phone: str, since: int) -> list[dict]:
        """Read the newest 100 rows from a single direct chat, oldest first."""
        jid = _jid(phone)
        if type(since) is not int or since <= 0:
            raise GowaError("Falta una fecha válida para iniciar la lectura.")
        try:
            start = datetime.fromtimestamp(since, timezone.utc).isoformat()
        except (OverflowError, OSError, ValueError):
            raise GowaError("Fecha de lectura fuera de rango.") from None
        result = self._request(
            "GET", f"/chat/{quote(jid, safe='')}/messages",
            params={"limit": 100, "start_time": start},
        )
        info, rows = result.get("chat_info"), result.get("data")
        if not isinstance(rows, list) or (info is not None and (
            not isinstance(info, dict) or info.get("jid") != jid
        )):
            raise GowaError("GOWA devolvió una conversación inesperada.", 200)
        # GOWA sorts newest first. Recheck time and conversation locally too.
        clean = [_text(row, jid, since) for row in reversed(rows[:100])]
        return sorted((record for record in clean if record), key=lambda r: r["ts"])

    def send(self, phone: str, body: str, idempotency_key: str | None = None) -> str:
        """Send one plain-text message; ambiguous failures are never retried."""
        _jid(phone)
        if not isinstance(body, str) or not body.strip() or len(body.encode("utf-8")) > 65536:
            raise GowaError("Texto vacío o demasiado largo.")
        headers = {}
        if idempotency_key is not None:
            if not re.fullmatch(r"[!-~]{1,255}", idempotency_key):
                raise GowaError("Identificador de envío inválido.")
            headers["Idempotency-Key"] = idempotency_key
        result = self._request(
            "POST", "/send/message", headers=headers, json={"phone": phone, "message": body}
        )
        if not _valid_id(result.get("message_id")):
            raise GowaError("GOWA no confirmó el identificador de envío.", 200)
        return result["message_id"]
