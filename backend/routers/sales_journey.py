"""Separated PWA seller and ERP management contracts for the first pilot."""
from datetime import date
from fastapi import APIRouter, Depends, HTTPException, Response, Query
from typing import Literal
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


from backend.services import sales_attention, sales_client_tools

@router.put("/distribuidora/pwa/sales/journeys/{journey_id}/clients/{client_id}/attention")
def attention(journey_id:int,client_id:int,body:sales_attention.AttentionInput,response:Response,
              user:dict=Depends(require_seller)):
    response.headers["Cache-Control"]="no-store"
    return sales_attention.record(user,journey_id,client_id,body)

@router.get("/distribuidora/pwa/sales/clients")
def clients(response:Response,mode:Literal["all","inactive","no_history","no_geo","no_phone"]="all",
            sort:Literal["oldest","value","city","drop"]="oldest",q:str=Query("",max_length=100),offset:int=Query(0,ge=0,le=10000),user:dict=Depends(require_seller)):
    response.headers["Cache-Control"]="private, no-store"
    return sales_client_tools.portfolio(user,mode,q,offset,sort) if sort!="oldest" else sales_client_tools.portfolio(user,mode,q,offset)

@router.get("/distribuidora/pwa/sales/clients/{client_id}")
def client_profile(client_id:int,response:Response,user:dict=Depends(require_seller)):
    response.headers["Cache-Control"]="private, no-store"
    return sales_client_tools.profile(user,client_id)

from backend.services import sales_rutero


@router.get("/distribuidora/pwa/sales/calls")
def phone_list(response: Response, user: dict=Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_rutero.calls(user)


@router.post("/distribuidora/pwa/sales/calls")
def register_call(body: sales_rutero.PhoneCall, response: Response, user: dict=Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_rutero.calls(user, body)


@router.put("/distribuidora/sales-management/achao")
def achao(body: sales_rutero.Schedule, response: Response, user: dict=Depends(require_management_access)):
    response.headers["Cache-Control"] = "no-store"
    return sales_rutero.save_schedule(user, body)


@router.get("/distribuidora/sales-management/candidates")
def route_candidates(response: Response, user: dict=Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_rutero.candidates(user)


@router.get("/distribuidora/sales-management/quellon")
def route_quellon(response: Response, user: dict=Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_rutero.quellon(user)


@router.get("/distribuidora/pwa/sales/orders")
def my_orders(response: Response, user: dict = Depends(require_seller)):
    from backend.services import sales_orders
    response.headers["Cache-Control"] = "private, no-store"
    return sales_orders.report(user)


@router.get("/distribuidora/sales-management/orders")
def team_orders(response: Response, period: Literal["day","week"] | None = None, user: dict = Depends(require_management_access)):
    from backend.services import sales_orders
    if not is_owner(user):
        raise HTTPException(403, "Solo gerencia.")
    response.headers["Cache-Control"] = "private, no-store"
    if period:
        return sales_orders.report(user, management=True, period=period)
    return sales_orders.report(user, management=True)


from backend.services import sales_commercial


@router.get("/distribuidora/pwa/sales/results")
def my_results(response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_commercial.results(user)


@router.get("/distribuidora/pwa/sales/catalog")
def seller_catalog(response: Response, q: str = Query("", max_length=80), user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_commercial.catalog(user, q)


@router.get("/distribuidora/sales-management/plan/{code}")
def get_plan(code: str, response: Response, user: dict = Depends(require_management_access)):
    if not is_owner(user):
        raise HTTPException(403, "Solo gerencia.")
    response.headers["Cache-Control"] = "private, no-store"
    return sales_commercial.manage(user, code)


@router.put("/distribuidora/sales-management/plan/{code}")
def save_plan(code: str, body: sales_commercial.Plan, response: Response, user: dict = Depends(require_management_access)):
    if not is_owner(user):
        raise HTTPException(403, "Solo gerencia.")
    response.headers["Cache-Control"] = "private, no-store"
    return sales_commercial.manage(user, code, body)


@router.get("/distribuidora/pwa/sales/route-summary")
def route_summary(response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_client_tools.route_summary(user)


@router.get("/distribuidora/pwa/sales/field-catalog")
def field_catalog(response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_commercial.field_catalog(user)

from backend.services import sales_publications

def publication_owner(user):
    if not is_owner(user):
        raise HTTPException(403,"Solo gerencia.")
    return user

@router.get("/distribuidora/pwa/sales/publications")
def publications(response: Response,user:dict=Depends(require_seller)):
    response.headers["Cache-Control"]="private, no-store"
    return sales_publications.seller_publications(user)

@router.get("/distribuidora/sales-management/strategies")
def strategies(response:Response,user:dict=Depends(require_management_access)):
    response.headers["Cache-Control"]="private, no-store"
    return sales_publications.strategies(publication_owner(user))

@router.post("/distribuidora/sales-management/strategies")
def create_strategy(body:sales_publications.Strategy,user:dict=Depends(require_management_access)):
    return sales_publications.save_strategy(publication_owner(user),body)

@router.put("/distribuidora/sales-management/strategies/{ident}")
def update_strategy(ident:int,body:sales_publications.Strategy,user:dict=Depends(require_management_access)):
    return sales_publications.save_strategy(publication_owner(user),body,ident)

@router.get("/distribuidora/sales-management/focus-products")
def focus_products(response:Response,q:str=Query("",min_length=2,max_length=80),user:dict=Depends(require_management_access)):
    response.headers["Cache-Control"]="private, no-store"
    return sales_publications.products(publication_owner(user),q)

@router.get("/distribuidora/sales-management/focus")
def get_focus(response:Response,week:date|None=None,user:dict=Depends(require_management_access)):
    response.headers["Cache-Control"]="private, no-store"
    return sales_publications.focus(publication_owner(user),week)

@router.put("/distribuidora/sales-management/focus")
def put_focus(body:sales_publications.Focus,user:dict=Depends(require_management_access)):
    return sales_publications.focus(publication_owner(user),body.week_start,body)


@router.post("/distribuidora/pwa/sales/clients/{client_id}/recovery")
def check_recovery(client_id: int, body: sales_publications.RecoveryCheck,
                   response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_publications.recovery(user, client_id, body)


from uuid import UUID
from backend.services import sales_discount_requests as discounts


@router.put("/distribuidora/pwa/sales/discount-requests/{ticket}")
def request_discount(ticket: UUID, body: discounts.Proposal, response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return discounts.seller_ticket(user, ticket, body, create=True)


@router.post("/distribuidora/pwa/sales/discount-requests/{ticket}/check")
def check_discount(ticket: UUID, body: discounts.Proposal, response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return discounts.seller_ticket(user, ticket, body)


@router.post("/distribuidora/pwa/sales/discount-requests/{ticket}/cancel")
def cancel_discount(ticket: UUID, response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return discounts.cancel(user, ticket)


@router.get("/distribuidora/sales-management/discount-requests")
def discount_queue(response: Response, user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return discounts.queue(publication_owner(user))


@router.post("/distribuidora/sales-management/discount-requests/{ticket}/{decision}")
def decide_discount(ticket: UUID, decision: Literal["approve", "reject"], response: Response,
                    user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return discounts.decide(publication_owner(user), ticket, decision == "approve")


from backend.services import sales_contacts


@router.get("/distribuidora/pwa/sales/contacts")
def contact_directory(response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_contacts.directory(user)


@router.put("/distribuidora/pwa/sales/contacts/{client}/{ticket}")
def save_contact(client: int, ticket: UUID, body: sales_contacts.Edit,
                 response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_contacts.update(user, client, ticket, body)


@router.get("/distribuidora/sales-management/contacts")
def contact_inbox(response: Response, user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_contacts.inbox(publication_owner(user))


@router.post("/distribuidora/sales-management/contacts/{ticket}/processed")
def process_contact(ticket: UUID, response: Response, user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_contacts.processed(publication_owner(user), ticket)


@router.get("/distribuidora/sales-management/portfolio")
def management_portfolio(response: Response, user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_contacts.management_clients(publication_owner(user))


@router.get("/distribuidora/sales-management/portfolio/{client_id}")
def management_profile(client_id: int, response: Response, user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_client_tools.profile(publication_owner(user),client_id,management=True)


@router.post("/distribuidora/sales-management/strategies/{ident}/split")
def split_strategy(ident:int, body:sales_publications.Split, user:dict=Depends(require_management_access)):
    return sales_publications.split_strategy(publication_owner(user),ident,body)


from backend.services import route_rules


@router.get("/distribuidora/sales-management/rules")
def rules_list(response:Response,user:dict=Depends(require_management_access)):
    response.headers["Cache-Control"]="private, no-store"
    return route_rules.manage(publication_owner(user))


@router.put("/distribuidora/sales-management/rules")
def rules_update(body:route_rules.Change,user:dict=Depends(require_management_access)):
    return route_rules.manage(publication_owner(user),change=body)


@router.post("/distribuidora/sales-management/rules/sync")
def rules_sync(user:dict=Depends(require_management_access)):
    return route_rules.manage(publication_owner(user),sync=True)


from backend.services import sales_recovery


@router.get("/distribuidora/pwa/sales/recovery")
def recovery_list(response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_recovery.report(user)


@router.post("/distribuidora/pwa/sales/recovery/{client_id}")
def recovery_result(client_id: int, body: sales_recovery.Result, response: Response,
                    user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_recovery.record(user, client_id, body)


@router.get("/distribuidora/sales-management/recovery/{code}")
def recovery_management(code: str, response: Response, user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_recovery.report(publication_owner(user), code)


@router.get("/distribuidora/sales-management/recovery-board")
def recovery_board(response: Response, user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_recovery.board(publication_owner(user))


from backend.services import recovery_assignments


@router.post("/distribuidora/sales-management/recovery-tasks")
def assign_recovery(body: recovery_assignments.Selection, user: dict = Depends(require_management_access)):
    return recovery_assignments.assign(publication_owner(user), body)


@router.get("/distribuidora/sales-management/recovery-tasks")
def track_recovery(response: Response, days: int = Query(30, ge=14, le=90),
                   user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return recovery_assignments.tracking(publication_owner(user), management=True, days=days)


@router.get("/distribuidora/pwa/sales/recovery-tasks")
def my_recovery_tasks(response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return recovery_assignments.tracking(user)


from backend.services import sales_opportunities


@router.get("/distribuidora/pwa/sales/opportunities")
def seller_opportunities(response: Response, user: dict = Depends(require_seller)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_opportunities.report(user)


@router.get("/distribuidora/sales-management/opportunities")
def management_opportunities(response: Response, user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_opportunities.report(publication_owner(user), management=True)


from backend.services import sales_coverage


@router.get("/distribuidora/sales-management/coverage/{seller}")
def management_coverage(seller: str, response: Response, cutoff: date | None = None,
                        user: dict = Depends(require_management_access)):
    response.headers["Cache-Control"] = "private, no-store"
    return sales_coverage.report(publication_owner(user), seller, cutoff)
