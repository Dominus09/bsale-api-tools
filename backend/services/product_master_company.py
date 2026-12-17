"""Company membership follows the per-company links maintained by the catalog job."""
from fastapi import HTTPException


MEMBERSHIP = """EXISTS (
    SELECT 1 FROM bsale.product_master_variants link
    JOIN bsale.companies company ON company.company_id=link.company_id AND company.active
    WHERE link.product_master_id=products_master.id AND link.company_id=%s
      AND link.mapping_status IN ('AUTO_EXACT','MANUAL','AMBIGUOUS')
)"""


def check_company(user, company_id):
    if company_id is None:
        return
    if company_id < 1 or company_id > 2147483647:
        raise HTTPException(422, "Selecciona una empresa válida.")
    if getattr(user.get("_multiapp_scope"), "companies_unverified", False):
        raise HTTPException(503, "No se pudieron verificar las empresas autorizadas.")
    allowed = user.get("company_ids")
    if allowed is not None and company_id not in allowed:
        raise HTTPException(403, "Sin acceso a la empresa seleccionada.")
