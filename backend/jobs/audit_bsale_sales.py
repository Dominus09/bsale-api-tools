"""READ-ONLY sales inventory pilot. One closed UTC emission date, company 3/office 1.

No changes to Bsale, PostgreSQL data, existing syncs, or stock. No payloads/secrets
printed. Compare technical document IDs from strictly paginated Bsale listings
against the existing legacy and RAW sources. Exit 2 for differences, 1 for an
incomplete/failed audit. This is not a backfill or a reconciliation of line items.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import os
import sys

from backend.db import get_connection
from backend.services.bsale.companies import BsaleCompany
from backend.services.bsale_raw.core.client import build_company_client
from backend.services.bsale_raw.core.rate_limit import (
    CompanyRateLimiters, PriorityRateLimiter, RateLimitConfig, RequestPriority, TokenBucket,
)
from backend.services.bsale_raw.core.registry import optional_int, optional_relation_id, optional_unix_date
from backend.services.bsale_raw.core.snapshot import fetch_snapshot, SnapshotValidationError

COMPANY = 3
OFFICE = 1
TYPES = (1, 6, 9)
STATES = (0, 1)
ENDPOINT = "https://api.bsale.io/v1/documents.json"
MAX_PAGES = 100
MAX_SAMPLE = 10


@dataclass(frozen=True)
class Header:
    id: int
    state: int | None
    client_id: int | None
    amount: Decimal | None


def strict_int(value, *, field):
    if isinstance(value, bool):
        raise SnapshotValidationError(f"Invalid {field}")
    return optional_int(value)


def amount_value(value):
    if value is None:
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise SnapshotValidationError("Invalid amount") from None
    if not number.is_finite():
        raise SnapshotValidationError("Non-finite amount")
    return number


def parse_header(item, *, day, document_type, state=None):
    doc_id = strict_int(item.get("id"), field="id")
    actual_state = strict_int(item.get("state"), field="state")
    if doc_id is None or doc_id <= 0 or actual_state not in STATES:
        raise SnapshotValidationError("Invalid document id/state")
    if optional_relation_id(item.get("office")) != OFFICE:
        raise SnapshotValidationError("Unexpected office; filter cannot be trusted")
    if optional_relation_id(item.get("document_type")) != document_type:
        raise SnapshotValidationError("Unexpected document type; filter cannot be trusted")
    if optional_unix_date(item.get("emissionDate")) != day:
        raise SnapshotValidationError("Unexpected emission date")
    if state is not None and actual_state != state:
        raise SnapshotValidationError("Unexpected state; filter cannot be trusted")
    return Header(doc_id, actual_state, optional_relation_id(item.get("client")), amount_value(item.get("totalAmount")))


def fetch_headers(client, day, document_type, state=None):
    start = datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    params = {"officeid": OFFICE, "documenttypeid": document_type,
              "emissiondaterange": f"[{int(start.timestamp())},{int(end.timestamp())-1}]"}
    if state is not None:
        params["state"] = state
    snap = fetch_snapshot(client, ENDPOINT, params=params, limit=50, max_pages=MAX_PAGES)
    result = {}
    for entry in snap.items:
        header = parse_header(entry.payload, day=day, document_type=document_type, state=state)
        if header.id in result:
            raise SnapshotValidationError("Duplicate technical document ID in API pagination")
        result[header.id] = header
    if len(result) != snap.api_count:
        raise SnapshotValidationError("API count differs from unique document count")
    return result


def inventory(client, day, document_type):
    # Explicit states are the primary inventory. Unfiltered listing is a cross-check:
    # the provider might default to only active documents; report this, do not infer.
    unfiltered = fetch_headers(client, day, document_type)
    active = fetch_headers(client, day, document_type, 0)
    cancelled = fetch_headers(client, day, document_type, 1)
    if active.keys() & cancelled.keys():
        raise SnapshotValidationError("Document appeared in both states; retry closed window")
    union = {**active, **cancelled}
    if unfiltered.keys() - union.keys() or any(
        union[k] != h for k, h in unfiltered.items()
    ):
        raise SnapshotValidationError("Unfiltered and explicit state snapshots disagree; retry window")
    return union, {"unfiltered":len(unfiltered), "state_0":len(active), "state_1":len(cancelled),
                   "not_in_unfiltered":len(union.keys()-unfiltered.keys())}


def compare(api, local):
    missing = sorted(api.keys()-local.keys())
    extra = sorted(local.keys()-api.keys())
    common = api.keys() & local.keys()
    state = sorted(k for k in common if api[k].state != local[k].state)
    clients = sorted(k for k in common if api[k].client_id != local[k].client_id)
    amounts = sorted(k for k in common if api[k].amount != local[k].amount)
    unknown_amounts = sum(h.amount is None for h in api.values())
    def summary(ids):
        return {"count":len(ids),"sample_ids":ids[:MAX_SAMPLE]}
    return {"api_documents":len(api),"local_documents":len(local),
            "missing":summary(missing),"extra":summary(extra),
            "state_mismatch":summary(state),"client_mismatch":summary(clients),
            "amount_mismatch":summary(amounts),"api_amount_unavailable":unknown_amounts,
            "exact_header_match":not(any((missing,extra,state,clients,amounts)) or unknown_amounts)}


def read_connection():
    conn=get_connection()
    try:
        conn.set_session(readonly=True,autocommit=True)
        with conn.cursor() as cur:
            cur.execute("SET statement_timeout = '30s'")
            cur.execute("SET lock_timeout = '3s'")
        return conn
    except Exception:
        conn.close()
        raise


def source_company():
    # Resolve token only inside the configured runtime, never accept via CLI.
    with closing(read_connection()) as conn, conn.cursor() as cur:
        cur.execute("""SELECT s.name,s.token_env,c.bsale_token
            FROM bsale_raw.sources s JOIN bsale.companies c USING(company_id)
            WHERE s.company_id=%s AND s.active IS TRUE AND c.active IS TRUE""",(COMPANY,))
        row=cur.fetchone()
        if not row or not row[1] or row[1]!=row[2]:
            raise RuntimeError("Source not configured or token mapping differs")
        token=os.getenv(row[1],"").strip()
        if not token:
            raise RuntimeError("Configured token missing")
        cur.execute("""SELECT document_type_id FROM distribuidora.document_type_roles
            WHERE company_id=%s AND active IS TRUE AND role IN ('BOLETA','FACTURA','NOTA_CREDITO')""",(COMPANY,))
        if {int(r[0]) for r in cur.fetchall()}!=set(TYPES):
            raise RuntimeError("Unexpected active document roles; review before audit")
    return BsaleCompany(COMPANY,row[0] or "",row[1],token)


def local_inventory(day,document_type):
    start=datetime.combine(day,datetime.min.time(),tzinfo=timezone.utc)
    end=start+timedelta(days=1)
    with closing(read_connection()) as conn, conn.cursor() as cur:
        cur.execute("""SELECT document_id,state,client_id,total_amount
            FROM distribuidora.documents WHERE company_id=%s AND office_id=%s AND document_type_id=%s
            AND emission_date >= %s AND emission_date < %s""",(COMPANY,OFFICE,document_type,start,end))
        legacy={r[0]:Header(r[0],r[1],r[2],r[3]) for r in cur.fetchall()}
        cur.execute("""SELECT d.bsale_id,d.state,d.client_id,d.total_amount,d.missing_since,
                d.details_complete,d.details_count,d.version_hash,
                (SELECT count(*) FROM bsale_raw.document_details x WHERE x.company_id=d.company_id AND x.document_id=d.bsale_id),
                (SELECT count(*) FROM bsale_raw.document_details x WHERE x.company_id=d.company_id AND x.document_id=d.bsale_id
                 AND x.document_version_hash IS DISTINCT FROM d.version_hash)
            FROM bsale_raw.documents d WHERE d.company_id=%s AND d.office_id=%s AND d.document_type_id=%s
                AND d.emission_date=%s""",(COMPANY,OFFICE,document_type,day))
        raw={};incomplete=0;marked_missing=0;detail_hash_mismatch=0
        for doc,state,client,amount,missing,complete,expected,version,actual,bad_hash in cur.fetchall():
            if missing is not None:
                marked_missing+=1
            else:
                raw[doc]=Header(doc,state,client,amount)
                if not complete or expected is None or expected!=actual or not version or bad_hash:
                    incomplete+=1
                if bad_hash:
                    detail_hash_mismatch+=1
        cur.execute("""SELECT count(*) FROM distribuidora.documents d
            WHERE d.company_id=%s AND d.office_id=%s AND d.document_type_id=%s
                AND d.emission_date >= %s AND d.emission_date < %s
                AND NOT EXISTS (SELECT 1 FROM distribuidora.document_details x WHERE x.document_id=d.document_id)""",
            (COMPANY,OFFICE,document_type,start,end))
        legacy_without_details=cur.fetchone()[0]
    return legacy,raw,{"raw_marked_missing":marked_missing,"raw_incomplete_details":incomplete,
                       "raw_details_hash_mismatch":detail_hash_mismatch,
                       "legacy_without_any_details":legacy_without_details}


def audit(day, client):
    reports=[]
    for doc_type in TYPES:
        api,state_counts=inventory(client,day,doc_type)
        legacy,raw,details=local_inventory(day,doc_type)
        report={"company_id":COMPANY,"office_id":OFFICE,"emission_date":day.isoformat(),
                "document_type_id":doc_type,"api_states":state_counts,
                "legacy":compare(api,legacy),"raw":compare(api,raw),"detail_diagnostics":details}
        reports.append(report)
        print(json.dumps(report,ensure_ascii=False),flush=True)
    return reports


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day",required=True,type=date.fromisoformat)
    args=parser.parse_args(argv)
    if args.day>=datetime.now(timezone.utc).date():
        parser.error("Select a closed UTC emission date, not today or the future")
    client=None
    try:
        company=source_company()
        # Dedicated audit process: low local request budget, no new env var.
        # Existing independent Coolify jobs can still consume the same API quota.
        limiter=CompanyRateLimiters(lambda _:PriorityRateLimiter(TokenBucket(RateLimitConfig(1.0,1))))
        client=build_company_client(company,limiter,RequestPriority.P6_CLIENTS_CONFIG,
                                    connect_timeout=5,read_timeout=20,max_attempts=3)
        reports=audit(args.day,client)
        matched=all(r["legacy"]["exact_header_match"] and r["raw"]["exact_header_match"]
                    and not r["detail_diagnostics"]["raw_incomplete_details"]
                    and not r["detail_diagnostics"]["raw_marked_missing"]
                    for r in reports)
        print(json.dumps({"status":"HEADER_MATCH" if matched else "DIFFERENCES",
                          "types_completed":len(reports),
                          "line_completeness":"NOT_VERIFIED_AGAINST_API"}),flush=True)
        return 0 if matched else 2
    except Exception as exc:
        # Exception text from API/DB can contain payload fragments or sensitive data.
        print(json.dumps({"status":"AUDIT_INCOMPLETE","error_class":type(exc).__name__,
                          "http_status":getattr(exc,"status",None)}),file=sys.stderr,flush=True)
        return 1
    finally:
        if client is not None:
            client.session.close()


if __name__=="__main__":
    raise SystemExit(main())
