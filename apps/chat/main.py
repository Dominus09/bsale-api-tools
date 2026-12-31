"""Quillotana Chat. Run with uvicorn main:create_app --factory --workers 1."""

import asyncio
from base64 import b64encode
from contextlib import asynccontextmanager
from hashlib import sha256
import logging
import os
from pathlib import Path
import re
from threading import Thread
from typing import Literal

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, StrictBool, UUID4, field_validator

import auth
import luna
import sales
import service
from catalog import CatalogError


OUT = Path(__file__).resolve().parent / "out"
LOG = logging.getLogger("uvicorn.error")


class Payload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    @field_validator("*", mode="before")
    @classmethod
    def clean(cls, value):
        if isinstance(value, str):
            value.encode("utf-8")
            if re.search(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]", value):
                raise ValueError("Texto inválido.")
            return value.strip()
        return value


class Target(Payload):
    phone: str = Field(pattern=r"^569[0-9]{8}$")


class Contact(Target):
    mode: Literal["manual", "copilot", "auto"] | None = None
    status: Literal["open", "resolved"] | None = None
    note: str | None = Field(default=None, max_length=1000)
    read: StrictBool = False


class Send(Target):
    body: str = Field(min_length=1, max_length=2000)
    request_id: UUID4


class Suggest(Target):
    source: int = Field(strict=True, gt=0, le=2**63 - 1)


class Search(Target):
    query: str = Field(min_length=2, max_length=80)


class QuoteItem(Payload):
    variant: int = Field(strict=True, gt=0, le=2**53 - 1)
    quantity: int = Field(strict=True, ge=1, le=9999)
    unit: Literal["box", "unit"]


class Quote(Target, QuoteItem):
    pass


class Basket(Target):
    items: list[QuoteItem] = Field(min_length=1, max_length=8)

    @field_validator("items")
    @classmethod
    def distinct(cls, items):
        if len({row.variant for row in items}) != len(items):
            raise ValueError("Ajusta la cantidad del producto repetido.")
        return items


class Settings(Payload):
    prompt: str = Field(min_length=1, max_length=1500)
    cents: int = Field(strict=True, ge=0, le=100)


class SalesRecord(Payload):
    id: int = Field(strict=True, gt=0, le=2**53 - 1)


class OrderDecision(SalesRecord):
    action: Literal["approve", "reject"]


class ProductAlias(Payload):
    phrase: str = Field(min_length=3, max_length=55)
    variant: int = Field(strict=True, gt=0, le=2**53 - 1)


def _headers(index):
    # The static Next export includes inline hydration scripts. Authorize only
    # their exact contents at startup, leaving arbitrary inline JS disabled.
    html = index.read_text(encoding="utf-8") if index.is_file() else ""
    scripts = re.findall(r"<script\b[^>]*>(.*?)</script\s*>", html, re.I | re.S)
    hashes = sorted({
        "'sha256-" + b64encode(sha256(script.encode()).digest()).decode() + "'"
        for script in scripts if script.strip()
    })
    policy = (
        "default-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'; "
        "connect-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; "
        "font-src 'self' data:; script-src 'self' " + " ".join(hashes)
    )
    return {
        "Cache-Control": "no-store",
        "Content-Security-Policy": policy.strip(),
        "Strict-Transport-Security": "max-age=31536000",
        "X-Content-Type-Options": "nosniff",
        "X-Frame-Options": "DENY",
        "Referrer-Policy": "no-referrer",
        "Permissions-Policy": "camera=(), microphone=(), geolocation=()",
    }


def create_app(chat=None, worker=True):
    owned = chat is None

    @asynccontextmanager
    async def lifespan(_app):
        thread = None
        if worker:
            thread = Thread(target=chat.loop, name="chat-sync", daemon=True)
            thread.start()
        try:
            yield
        finally:
            if thread:
                chat.stop.set()
                await asyncio.to_thread(thread.join)
            if owned:
                try:
                    chat.gowa.close()
                finally:
                    chat.db.close()

    app = FastAPI(lifespan=lifespan, openapi_url=None, docs_url=None, redoc_url=None)
    auth.install(app)
    username = os.environ["CHAT_USERNAME"]
    headers = _headers(OUT / "index.html")
    if owned:
        chat = service.configured()

    @app.middleware("http")
    async def security(request: Request, call_next):
        try:
            response = await call_next(request)
        except Exception as exc:
            # Never put request data, credentials or upstream responses in logs.
            LOG.error("Error interno en la bandeja (%s)", type(exc).__name__)
            response = JSONResponse({"detail": "No se pudo completar la operación."}, status_code=500)
        response.headers.update(headers)
        return response

    @app.exception_handler(RequestValidationError)
    async def invalid(_request, _exc):
        return JSONResponse({"detail": "Revisa los datos enviados."}, status_code=422)

    @app.exception_handler(sales.ReviewError)
    @app.exception_handler(service.Conflict)
    async def conflict(_request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=409)

    @app.exception_handler(CatalogError)
    async def erp_unavailable(_request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=503)

    @app.get("/health")
    async def health():
        return {"ok": True, "release": luna.RELEASE}

    @app.get("/api/state")
    def state():
        return {**chat.snapshot(), "username": username, "release": luna.RELEASE}

    @app.post("/api/connections")
    def connections(data: Target):
        return chat.check_connections(data.phone)

    @app.post("/api/catalog")
    def catalog(data: Search):
        return chat.search(data.phone, data.query)

    # Staff-only tools. The session and origin checks cover all /api routes.
    # Neither customer messages nor the browser can choose the ERP scope.
    @app.get("/api/opportunities")
    def opportunities():
        return sales.opportunities(chat.catalog)

    @app.get("/api/orders")
    def orders():
        return {"orders": sales.orders(chat.db, chat.contacts)}

    @app.post("/api/orders")
    def review_order(data: OrderDecision):
        sales.decide(chat.db, chat.contacts, chat.catalog, data.id, data.action)
        return {"ok": True}

    @app.get("/api/aliases")
    def aliases():
        return {"aliases": sales.aliases(chat.db)}

    @app.post("/api/aliases")
    def add_alias(data: ProductAlias):
        sales.add_alias(chat.db, chat.catalog, data.phrase, data.variant)
        return {"ok": True}

    @app.post("/api/aliases/remove")
    def remove_alias(data: SalesRecord):
        sales.remove_alias(chat.db, data.id)
        return {"ok": True}

    @app.post("/api/quote")
    def quote(data: Quote):
        return chat.quote(data.phone, data.variant, data.quantity, data.unit)

    @app.post("/api/basket")
    def basket(data: Basket):
        return chat.basket(data.phone, [line.model_dump() for line in data.items])

    @app.post("/api/contact")
    def contact(data: Contact):
        changes = data.model_dump(exclude={"phone"}, exclude_unset=True, exclude_none=True)
        chat.edit(data.phone, **changes)
        return {"ok": True}

    @app.post("/api/send")
    def send(data: Send):
        chat.send(data.phone, data.body, str(data.request_id))
        return {"ok": True}

    @app.post("/api/suggest")
    def suggest(data: Suggest):
        return {"draft": chat.suggest(data.phone, data.source)}

    @app.post("/api/settings")
    def settings(data: Settings):
        chat.update_settings(data.prompt, data.cents)
        return {"ok": True}

    if OUT.is_dir():
        app.mount("/", StaticFiles(directory=OUT, html=True), name="site")
    return app
