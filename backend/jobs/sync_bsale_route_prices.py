"""Refresh BC sales lists independently of costs and stock."""
import logging

from backend.services.bsale.catalog_job import run_locked
from backend.services.bsale.prices_costs_sync import _run_prices


def refresh(company, *, client_factory, connection_factory):
    result = {"company_id": company.company_id}
    if company.company_id != 3:
        return dict(result, ok=True, skipped=True)
    try:
        _, prices = _run_prices(company, client_factory(company), connection_factory, (13, 16))
        if set(prices["complete_lists"]) != {13, 16} or prices["degraded_lists"]:
            return dict(result, ok=False, error="Listas de ruta incompletas")
        return dict(result, ok=True, prices=prices)
    except Exception as exc:
        return dict(result, ok=False, error=type(exc).__name__)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    code, _ = run_locked(job="sync_bsale_route_prices", company_phases={"route_prices": refresh},
                         include_global_steps=False)
    raise SystemExit(code)
