"""Solo simulación. No crea ni cambia movimientos de remuneraciones."""
from decimal import Decimal
from typing import Literal

from fastapi import APIRouter, Depends, Query, Response
from pydantic import BaseModel, ConfigDict, Field

from backend.auth.multiapp import require_pwa_profiles
from backend.auth.permissions import require_management_access
from backend.services.distribuidora.transport_productivity import run


def _private(response: Response):
    response.headers["Cache-Control"] = "private, no-store"


router = APIRouter(prefix="/distribuidora", tags=["Productividad de transporte"], dependencies=[Depends(_private)])
BASE = "/bonos-transporte"
management = Depends(require_management_access)
participant = Depends(require_pwa_profiles("chofer", "bodega"))


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    month: str = Field(pattern=r"^\d{4}-\d{2}$")
    revision: str = Field(min_length=64, max_length=64)


class Register(Request):
    name: str = Field(min_length=3, max_length=80)


class Reason(Request):
    reason: str = Field(min_length=5, max_length=300)


class Assignment(Reason):
    plan_id: int = Field(gt=0, strict=True)
    keys: list[str] = Field(max_length=10)


class Review(Reason):
    plan_id: int = Field(gt=0, strict=True)
    key: str = Field(pattern=r"^[up]:[1-9]\d{0,18}$")
    status: Literal["met", "failed", "pending", "excluded"]


class Volume(Reason):
    plan_id: int = Field(gt=0, strict=True)
    boxes: Decimal | None = Field(ge=0, le=100000, decimal_places=4, allow_inf_nan=False)


@router.get(BASE)
def dashboard(month: str = Query(...), user: dict = management):
    return run(user, month)


@router.get("/pwa/mi-productividad")
def my_progress(month: str = Query(...), user: dict = participant):
    return run(user, month, own=True)


@router.post(BASE + "/workers")
def register(data: Register, user: dict = management):
    return run(user, data.month, action="workers", fields=data.model_dump())


@router.post(BASE + "/crew")
def crew(data: Assignment, user: dict = management):
    return run(user, data.month, action="crew", fields=data.model_dump())


@router.post(BASE + "/review")
def review(data: Review, user: dict = management):
    return run(user, data.month, action="review", fields=data.model_dump())


@router.post(BASE + "/boxes")
def reconcile(data: Volume, user: dict = management):
    return run(user, data.month, action="boxes", fields=data.model_dump())


@router.post(BASE + "/close")
def close(data: Reason, user: dict = management):
    return run(user, data.month, action="close", fields=data.model_dump())


@router.post(BASE + "/reopen")
def reopen(data: Reason, user: dict = management):
    return run(user, data.month, action="reopen", fields=data.model_dump())
