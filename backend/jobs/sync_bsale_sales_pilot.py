"""BC sales RAW pilot: manual one-day download with persistent resume.

Usage after approved migration: python -m backend.jobs.sync_bsale_sales_pilot
--day YYYY-MM-DD --apply. Status mode is read-only and never calls Bsale.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date,datetime,timezone
import sys

from backend.db import get_connection
from backend.jobs.audit_bsale_sales import source_company
from backend.services.bsale_raw.core.client import build_company_client
from backend.services.bsale_raw.core.rate_limit import (
    CompanyRateLimiters,PriorityRateLimiter,RateLimitConfig,RequestPriority,TokenBucket,
)
from backend.services.bsale_raw.sales_sync import BoundedClient,process_day,status_rows,error_label


def show(rows):
    labels={1:"Boletas",6:"Facturas",9:"NC"}
    for r in rows:
        print(f"{labels.get(r['kind'],r['kind'])}: {r['complete']}/{r['expected']} "
              f"{r['status']} | pendientes={r['pending']} en proceso={r['processing']} "
              f"errores={r['errors']} {r['last_error'] or ''}",flush=True)
    complete=len(rows)==3 and all(r["status"]=="complete" for r in rows)
    print("RESULTADO: "+("DIA CONCILIADO" if complete else "PENDIENTE O POR REVISAR"),flush=True)
    return 0 if complete else 2


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--day",required=True,type=date.fromisoformat)
    mode=p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--apply",action="store_true")
    mode.add_argument("--status",action="store_true")
    p.add_argument("--max-documents",type=int,default=25,choices=range(1,51),metavar="1..50")
    p.add_argument("--refresh",action="store_true",help="Re-download all manifest bundles for this day")
    args=p.parse_args(argv)
    if args.day>=datetime.now(timezone.utc).date():
        p.error("Use a closed UTC emission day")
    if args.refresh and not args.apply:
        p.error("--refresh requires --apply")
    client=None
    try:
        with closing(get_connection()) as conn:
            with conn,conn.cursor() as cur:
                cur.execute("SELECT current_database()")
                if cur.fetchone()[0]!="analytics":
                    raise RuntimeError("Unexpected database")
                cur.execute("""SELECT to_regclass('bsale_raw.sales_sync_windows') IS NOT NULL
                    AND to_regclass('bsale_raw.sales_sync_documents') IS NOT NULL
                    AND to_regclass('bsale_raw.sales_document_meta') IS NOT NULL
                    AND to_regclass('bsale_raw.sales_document_change_log') IS NOT NULL""")
                if not cur.fetchone()[0]:
                    raise RuntimeError("Sales pilot migration required")
            print(f"BC | {args.day} | {'CARGA MANUAL RAW' if args.apply else 'SOLO ESTADO'}",flush=True)
            if args.status:
                conn.set_session(readonly=True)
                return show(status_rows(conn,args.day))
            company=source_company()
            limiter=CompanyRateLimiters(lambda _:PriorityRateLimiter(TokenBucket(RateLimitConfig(1.0,1))))
            client=build_company_client(company,limiter,RequestPriority.P6_CLIENTS_CONFIG,
                                        connect_timeout=5,read_timeout=20,max_attempts=3)
            return show(process_day(conn,BoundedClient(client),args.day,args.max_documents,args.refresh))
    except Exception as exc:
        print("CARGA NO CERTIFICADA | "+error_label(exc),file=sys.stderr,flush=True)
        return 1
    finally:
        if client is not None:
            client.session.close()


if __name__=="__main__":
    raise SystemExit(main())
