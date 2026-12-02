"""Separated PWA seller and ERP management contracts for the first pilot."""
from datetime import date
from fastapi import APIRouter, Depends, HTTPException, Response
from pydantic import BaseModel, ConfigDict, Field
from backend.auth.hierarchy import is_owner
from backend.auth.multiapp import require_pwa_profiles
from backend.auth.permissions import require_management_access
from backend.services import sales_journey as service

router = APIRouter(tags=["PWA Vendedores"])
require_seller = require_pwa_profiles("vendedor")


class StartJourney(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_date: date


class SellerLinkPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    user_id: int | None = Field(..., strict=True, gt=0, le=2147483647)
    expected_user_id: int | None = Field(..., strict=True, gt=0, le=2147483647)


@router.get("/distribuidora/pwa/sales/today")
def today(response: Response, user: dict=Depends(require_seller)):
    response.headers["Cache-Control"]="no-store"
    return service.get_today(user)


@router.post("/distribuidora/pwa/sales/start")
def start(body: StartJourney,response: Response,user: dict=Depends(require_seller)):
    response.headers["Cache-Control"]="no-store"
    return service.start_today(user,body.expected_date)


@router.get("/distribuidora/sales-management/today")
def management(response: Response,user: dict=Depends(require_management_access)):
    response.headers["Cache-Control"]="no-store"
    return service.get_management(user,owner=is_owner(user))


@router.patch("/distribuidora/sales-management/links/{code}")
def link(code: str,body: SellerLinkPatch,response: Response,user: dict=Depends(require_management_access)):
    if not is_owner(user):
        raise HTTPException(403,"Solo OWNER puede vincular vendedores.")
    response.headers["Cache-Control"]="no-store"
    return service.assign_seller(user,code,body.user_id,body.expected_user_id)


# Separate commercial contracts, using the same explicit PWA/ERP gates.
from backend.services import sales_visits

@router.post("/distribuidora/pwa/sales/journeys/{journey_id}/clients/{client_id}/result")
def record_visit(journey_id: int,client_id: int,body: sales_visits.VisitInput,response: Response,
                 user: dict=Depends(require_seller)):
    response.headers["Cache-Control"]="no-store"
    return sales_visits.submit(user,journey_id,client_id,body)

@router.post("/distribuidora/pwa/sales/journeys/{journey_id}/close")
def close_visit_journey(journey_id: int,body: sales_visits.CloseInput,response: Response,
                        user: dict=Depends(require_seller)):
    response.headers["Cache-Control"]="no-store"
    return sales_visits.close_journey(user,journey_id,body)

@router.get("/distribuidora/sales-management/journeys/{journey_id}")
def visit_detail(journey_id: int,response: Response,user: dict=Depends(require_management_access)):
    response.headers["Cache-Control"]="no-store"
    return sales_visits.management_detail(user,journey_id)

@router.get("/distribuidora/sales-management/journeys/{journey_id}/clients/{client_id}/photo")
def visit_photo(journey_id: int,client_id: int,user: dict=Depends(require_management_access)):
    data=sales_visits.management_photo(user,journey_id,client_id)
    return Response(content=data,media_type="image/jpeg",headers={"Cache-Control":"private, no-store","X-Content-Type-Options":"nosniff"})
