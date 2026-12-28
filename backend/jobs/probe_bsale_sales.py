"""Read-only bounded live probe: one Bsale sales document per type (BC).

Validates the existing raw bundle parser for sale types before any writer is
enabled. Includes taxes, not currently part of the OC raw bundle. No payloads,
customer names, tokens, or document URLs printed. No legacy/raw/stock writes.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date,datetime,timezone
import sys
from urllib.parse import urlsplit

from backend.jobs.audit_bsale_sales import (
    COMPANY,OFFICE,TYPES,amount_value,inventory,parse_header,read_connection,
    source_company,strict_int,
)
from backend.services.bsale_raw.core.client import build_company_client
from backend.services.bsale_raw.core.document_bundle import (
    build_header,build_child_rows,build_attribute_items,check_child_link,
    child_path,make_bundle,
)
from backend.services.bsale_raw.core.document_engine import document_pipeline_spec
from backend.services.bsale_raw.core.models import payload_hash
from backend.services.bsale_raw.core.rate_limit import (
    CompanyRateLimiters,PriorityRateLimiter,RateLimitConfig,RequestPriority,TokenBucket,
)
from backend.services.bsale_raw.core.registry import optional_relation_id
from backend.services.bsale_raw.core.snapshot import fetch_snapshot,SnapshotValidationError,utc_now

API="https://api.bsale.io/v1"
MAX_CHILD_PAGES=20
FIELDS=("quantity","netUnitValue","totalUnitValue","netAmount","taxAmount",
        "totalAmount","netDiscount","totalDiscount")


def taxes(client,header,doc_id):
    check_child_link(header,"document_taxes",doc_id)
    path=f"/v1/documents/{doc_id}/document_taxes"
    snapshot=fetch_snapshot(client,f"https://api.bsale.io{path}.json",max_pages=MAX_CHILD_PAGES)
    result={}
    for entry in snapshot.items:
        row=entry.payload
        key=strict_int(row.get("id"),field="tax row id")
        if key is None or key<=0 or key in result:
            raise SnapshotValidationError("Invalid or duplicate document tax row")
        if "href" in row and row["href"]!=f"https://api.bsale.io{path}/{key}.json":
            raise SnapshotValidationError("Unexpected document tax row href")
        if row.get("document") is not None and optional_relation_id(row["document"])!=doc_id:
            raise SnapshotValidationError("Document tax belongs to another document")
        tax_id=optional_relation_id(row.get("tax"))
        if tax_id is None or tax_id<=0:
            raise SnapshotValidationError("Document tax has no valid tax id")
        amount_value(row.get("totalAmount"))
        amount_value(row.get("exemptAmount"))
        result[key]=row
    return result


# Diagnostic labels are an allowlist: never log values, URLs or unknown keys.
HEADER_FIELDS=frozenset({
    "id","href","number","emissionDate","generationDate","expirationDate",
    "state","commercialState","totalAmount","netAmount","taxAmount","exemptAmount",
    "totalDiscount","netDiscount","client","office","document_type","details",
    "references","sellers","attributes","document_taxes","payments","urlPdf",
    "urlPublicView","urlXml","ted","token","address","municipality","city",
    "informedSii","dispatchDate","consumptionDate","salesId","updatedAt"
})


class HeaderChangedDuringFetch(SnapshotValidationError):
    """The complete canonical header changed between the two reads."""
    def __init__(self,before,after):
        super().__init__("Header changed during child fetch")
        if not isinstance(before,dict) or not isinstance(after,dict):
            self.fields=()
            self.other_count=1
            return
        changed={key for key in before.keys()|after.keys()
                 if key not in before or key not in after
                 or payload_hash(before[key])!=payload_hash(after[key])}
        self.fields=tuple(sorted(changed&HEADER_FIELDS))
        self.other_count=len(changed-HEADER_FIELDS)

    @property
    def safe_fields(self):
        return ",".join(self.fields) or "-"


# Compare only on the two reads. Never strip anything from the stored RAW payload.
_XML_AUTH_KEYS = frozenset({
    "Signature", "Expires", "AWSAccessKeyId", "Key-Pair-Id", "Policy",
    "X-Amz-Signature", "X-Amz-Date", "X-Amz-Expires", "X-Amz-Credential",
    "X-Amz-Security-Token", "X-Goog-Signature", "X-Goog-Date", "X-Goog-Expires",
    "X-Goog-Credential",
})


def _xml_resource(value):
    if not isinstance(value, str) or any(c.isspace() for c in value):
        return None
    try:
        link = urlsplit(value)
        if (link.scheme != "https" or not link.hostname or link.username is not None
                or link.port not in (None, 443) or link.path in ("", "/") or "#" in value):
            return None
    except ValueError:
        return None
    # Preserve even the order and encoding of non-authentication parameters.
    params = link.query.split("&")
    if not any(p.partition("=")[0] in ("Signature", "X-Amz-Signature", "X-Goog-Signature")
               and p.partition("=")[2] for p in params):
        return None
    return value.partition("?")[0], tuple(p for p in params if p.partition("=")[0] not in _XML_AUTH_KEYS)


def _same_sales_header(before, after):
    if payload_hash(before) == payload_hash(after):
        return True
    if not isinstance(before, dict) or not isinstance(after, dict):
        return False
    resource = _xml_resource(before.get("urlXml"))
    if resource is None or resource != _xml_resource(after.get("urlXml")):
        return False
    return payload_hash(before) == payload_hash({**after, "urlXml": before["urlXml"]})


def get_bundle(client,day,kind,expected):
    spec,child_specs=document_pipeline_spec("documents")
    doc_id=expected.id
    path=f"{API}/documents/{doc_id}.json"
    header=client.get_json(path)
    fetched_at=utc_now()
    if parse_header(header,day=day,document_type=kind)!=expected:
        raise SnapshotValidationError("Header changed since inventory")
    typed=build_header(spec,doc_id,header,frozenset((*TYPES,10,25)))
    children={}
    for name,child_spec in child_specs.items():
        check_child_link(header,name,doc_id)
        snap=fetch_snapshot(client,child_path(child_spec,doc_id),max_pages=MAX_CHILD_PAGES)
        children[name]=build_child_rows(name,child_spec,doc_id,snap)
    check_child_link(header,"attributes",doc_id)
    attrs=build_attribute_items(doc_id,fetch_snapshot(
        client,f"{API}/documents/{doc_id}/attributes.json",max_pages=MAX_CHILD_PAGES))
    tax_rows=taxes(client,header,doc_id)
    final_header=client.get_json(path)
    if not _same_sales_header(header, final_header):
        raise HeaderChangedDuringFetch(header,final_header)
    bundle=make_bundle(company_id=COMPANY,document_id=doc_id,header=header,typed=typed,
        children=children,attributes=attrs,api_fetched_at=fetched_at,children_fetched_at=utc_now())
    # Separate taxes until the new sales version hash/storage contract is designed.
    return bundle,tax_rows


def line_values(row):
    return (row.variant_id,*(amount_value(row.payload.get(k)) for k in FIELDS))


def compare_details(api,local):
    common=api.keys()&local.keys()
    differences={k:sum(api[i][n]!=local[i][n] for i in common)
                 for n,k in enumerate(("variant",*FIELDS))}
    return {"missing":len(api.keys()-local.keys()),"extra":len(local.keys()-api.keys()),
            "field_differences":differences,
            "match":api.keys()==local.keys() and not any(differences.values())}


def local_compare(bundle):
    with closing(read_connection()) as conn,conn.cursor() as cur:
        cur.execute("""SELECT l.detail_id,l.variant_id,l.quantity,l.net_unit_value,l.total_unit_value,
                   l.net_amount,l.tax_amount,l.total_amount,l.net_discount,l.total_discount
            FROM distribuidora.document_details l JOIN distribuidora.documents d USING(document_id)
            WHERE d.company_id=%s AND d.office_id=%s AND d.document_id=%s
              AND d.document_type_id=%s""",(COMPANY,OFFICE,bundle.document_id,bundle.document_type_id))
        local={r[0]:r[1:] for r in cur.fetchall()}
        cur.execute("""SELECT s.seller_id FROM distribuidora.document_sellers s
            JOIN distribuidora.documents d USING(document_id)
            WHERE d.company_id=%s AND d.office_id=%s AND d.document_id=%s AND d.document_type_id=%s""",
            (COMPANY,OFFICE,bundle.document_id,bundle.document_type_id))
        seller_rows=[r[0] for r in cur.fetchall()]
    api={r.key:line_values(r) for r in bundle.details}
    api_sellers={r.key for r in bundle.sellers}
    comparison=compare_details(api,local)
    return comparison,{"count":len(seller_rows),"match":api_sellers==set(seller_rows)
                            and len(seller_rows)==len(api_sellers)}


def run(day,client):
    print(f"BC | {day.isoformat()} | SOLO LECTURA | 1 muestra por tipo",flush=True)
    completed=0
    for kind,label in ((1,"Boleta"),(6,"Factura"),(9,"NC")):
        try:
            headers,_=inventory(client,day,kind)
            if not headers:
                print(f"{label}: SIN DOCUMENTOS (no probado)",flush=True)
                continue
            # Prefer active document, then stable technical ID.
            expected=min(headers.values(),key=lambda h:(h.state!=0,h.id))
            bundle,tax_rows=get_bundle(client,day,kind,expected)
            details,sellers=local_compare(bundle)
            absent=sum(r.variant_id is None for r in bundle.details)
            print(f"{label} {bundle.document_id}: API OK | lineas={len(bundle.details)} "
                  f"vendedores={len(bundle.sellers)} ref={len(bundle.references)} "
                  f"atrib={len(bundle.attributes)} imp={len(tax_rows)} sinSKU={absent}",flush=True)
            mismatch=",".join(k for k,v in details["field_differences"].items() if v) or "-"
            print(f"  Legacy: lineas {'OK' if details['match'] else 'DIF'} "
                  f"faltan={details['missing']} sobran={details['extra']} campos={mismatch} "
                  f"vendedores {'OK' if sellers['match'] else 'DIF'}",flush=True)
            completed+=1
        except Exception as exc:
            # Never print exception text (API/DB response may contain private data).
            status=getattr(exc,"status",None)
            print(f"{label}: NO VALIDADO | {type(exc).__name__} HTTP={status}",flush=True)
            # Authentication/rate failures should stop further traffic immediately.
            if status in (401,403,429):
                break
    print(f"RESULTADO: {completed}/3 muestras validadas. Sin escrituras. No certifica todo el dia.",flush=True)
    return 0 if completed==3 else 2


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--day",type=date.fromisoformat,required=True)
    args=p.parse_args(argv)
    if args.day>=datetime.now(timezone.utc).date():
        p.error("Use a closed UTC date")
    client=None
    try:
        company=source_company()
        limiter=CompanyRateLimiters(lambda _:PriorityRateLimiter(TokenBucket(RateLimitConfig(1.0,1))))
        client=build_company_client(company,limiter,RequestPriority.P6_CLIENTS_CONFIG,
                                    connect_timeout=5,read_timeout=20,max_attempts=3)
        return run(args.day,client)
    except Exception as exc:
        print(f"PROBE INCOMPLETO | {type(exc).__name__} HTTP={getattr(exc,'status',None)}",
              file=sys.stderr,flush=True)
        return 1
    finally:
        if client is not None:
            client.session.close()


if __name__=="__main__":
    raise SystemExit(main())
