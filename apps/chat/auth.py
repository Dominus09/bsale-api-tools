"""Private, single-worker chat pilot. Restarting the worker ends all sessions."""

from collections import deque
from hashlib import sha256
from hmac import compare_digest
import json
import os
import re
import secrets
from time import monotonic
from urllib.parse import urlsplit

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse


COOKIE = "__Host-quillotana-chat"
COOKIE_FLAGS = dict(path="/", secure=True, httponly=True, samesite="strict")
TTL = 8 * 3600
MAX_SESSIONS = 64
WINDOW = 300
PER_CLIENT = 5
GLOBAL_LIMIT = 40
MAX_BODY = 16384
MIN_PASSWORD_LENGTH = 8


def _configuration():
    user = os.getenv("CHAT_USERNAME", "")
    password = os.getenv("CHAT_PASSWORD", "")
    origin = os.getenv("CHAT_ORIGIN", "")
    if not user.strip():
        raise RuntimeError("Configura CHAT_USERNAME.")
    if len(password.strip()) < MIN_PASSWORD_LENGTH:
        raise RuntimeError(f"CHAT_PASSWORD debe tener al menos {MIN_PASSWORD_LENGTH} caracteres.")
    # Accept exactly the public HTTPS origin a browser will serialize, without
    # paths, userinfo, or a trailing slash. Never infer it from proxy headers.
    try:
        url = urlsplit(origin)
        host = url.hostname or ""
        port = url.port
        canonical = "https://" + host + (f":{port}" if port not in (None, 443) else "")
        valid = origin == canonical and port != 0 and re.fullmatch(r"[a-z0-9.-]+", host)
    except ValueError:
        valid = False
    if not valid:
        raise RuntimeError("Configura CHAT_ORIGIN con el origen HTTPS exacto, sin barra final.")
    return user.encode(), password.encode(), origin


def _error(status, message):
    return JSONResponse({"detail": message}, status_code=status)


async def _credentials(request):
    # Read a bounded body ourselves, so validation errors cannot echo credentials.
    if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/json":
        return None
    raw = bytearray()
    async for chunk in request.stream():
        if len(raw) + len(chunk) > MAX_BODY:
            return None
        raw.extend(chunk)
    try:
        data = json.loads(raw.decode())
        if isinstance(data, dict) and isinstance(data.get("username"), str) and isinstance(data.get("password"), str):
            return data["username"].encode(), data["password"].encode()
    except (ValueError, RecursionError):
        pass
    return None


def _session_id(request):
    return sha256(request.cookies.get(COOKIE, "").encode()).digest()


def install(app: FastAPI):
    user, password, origin = _configuration()
    sessions = {}
    failures = deque()

    @app.middleware("http")
    async def protect_api(request: Request, call_next):
        path = request.scope["path"]
        root = request.scope.get("root_path", "")
        if root and path.startswith(root + "/"):
            path = path[len(root):]
        if path != "/api" and not path.startswith("/api/"):
            return await call_next(request)
        origins = request.headers.getlist("origin")
        unsafe = request.method not in ("GET", "HEAD", "OPTIONS")
        now = monotonic()
        for key, expiry in list(sessions.items()):
            if expiry <= now:
                del sessions[key]
        if (unsafe or origins) and origins != [origin]:
            response = _error(403, "Origen no autorizado.")
        elif not (path == "/api/login" and request.method == "POST") and _session_id(request) not in sessions:
            response = _error(401, "Inicia sesión para continuar.")
        else:
            response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.post("/api/login")
    async def login(request: Request):
        credentials = await _credentials(request)
        if credentials is None:
            return _error(400, "Ingresa usuario y contraseña en formato JSON.")
        # Use the ASGI peer only. Never trust arbitrary X-Forwarded-For headers.
        # No awaits while checking and updating the bounded, global failure log.
        peer = request.client.host if request.client else "unknown"
        now = monotonic()
        while failures and failures[0][0] <= now - WINDOW:
            failures.popleft()
        if len(failures) >= GLOBAL_LIMIT or sum(ip == peer for _, ip in failures) >= PER_CLIENT:
            response = _error(429, "Demasiados intentos. Vuelve a intentarlo en unos minutos.")
            response.headers["Retry-After"] = str(WINDOW)
            return response
        user_ok = compare_digest(credentials[0], user)
        password_ok = compare_digest(credentials[1], password)
        if not (user_ok and password_ok):
            failures.append((now, peer))
            return _error(401, "Usuario o contraseña incorrectos.")
        sessions.pop(_session_id(request), None)
        if len(sessions) >= MAX_SESSIONS:
            del sessions[next(iter(sessions))]
        token = secrets.token_urlsafe(32)
        sessions[sha256(token.encode()).digest()] = now + TTL
        response = JSONResponse({"ok": True})
        response.set_cookie(COOKIE, token, max_age=TTL, **COOKIE_FLAGS)
        return response

    @app.post("/api/logout")
    async def logout(request: Request):
        sessions.pop(_session_id(request), None)
        response = JSONResponse({"ok": True})
        response.delete_cookie(COOKIE, **COOKIE_FLAGS)
        return response
