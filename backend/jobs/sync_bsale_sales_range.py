"""Manual bounded historical sales load for BC.

Run only in authorized backend with existing RAW 013. Repeat --apply on the
same range to resume. --status is database read-only, no API. --recheck
visits completed dates again and is not a full child refresh.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date,datetime,timezone
import sys
import time

from backend.db import get_connection
from backend.jobs.audit_bsale_sales import source_company
from backend.services.bsale_raw.core.client import build_company_client
from backend.services.bsale_raw.core.rate_limit import (
    CompanyRateLimiters,PriorityRateLimiter,RateLimitConfig,RequestPriority,TokenBucket,
)
from backend.services.bsale_raw.sales_sync import error_label
from backend.services.bsale_raw.sales_range import (
    RangeClient,RangeResult,days_between,read_progress,run_range,compact_day,
)


def show(result):
    rows=result.days
    done=sum(r.complete for r in rows)
    missing=sum(r.windows<3 for r in rows)
    incomplete=[r for r in rows if not r.complete]
    print(f"DIAS CONCILIADOS: {done}/{len(rows)} | visitados={result.processed} "
          f"| omitidos por certificados={result.skipped}",flush=True)
    print(f"DOCS INVENTARIADOS: {sum(r.stored for r in rows)}/{sum(r.expected for r in rows)} "
          f"| dias sin inventario completo={missing} | errores={sum(r.errors for r in rows)} "
          f"| bloqueos={sum(r.blocked for r in rows)}",flush=True)
    if incomplete:
        print("PRIMER DIA PENDIENTE: "+incomplete[0].day.isoformat(),flush=True)
        for r in incomplete:
            if r.errors or r.blocked or r.processing:
                print(compact_day(r),flush=True)
    if result.stop_reason:
        print("PAUSA: "+result.stop_reason,flush=True)
    print("RESULTADO: "+("RANGO CONCILIADO SEGUN REGISTRO" if result.complete else
                         "RANGO PENDIENTE O POR REVISAR"),flush=True)
    print("Cobertura registrada, no prueba de ausencia de cambios posteriores.",flush=True)
    return 0 if result.complete else 2


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--from",dest="start",required=True,type=date.fromisoformat)
    p.add_argument("--to",dest="end",required=True,type=date.fromisoformat)
    mode=p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--apply",action="store_true")
    mode.add_argument("--status",action="store_true")
    p.add_argument("--recheck",action="store_true")
    p.add_argument("--max-minutes",type=int,default=60,choices=range(1,121),metavar="1..120")
    p.add_argument("--max-gets",type=int,default=2400,choices=range(1,4801),metavar="1..4800")
    p.add_argument("--max-documents",type=int,default=50,choices=range(1,51),metavar="1..50",
                   help="Documents per logical batch; drain all eligible IDs of each day by default")
    p.add_argument("--single-batch",action="store_true",
                   help="Stop each day after one batch (previous pilot behavior)")
    p.add_argument("--rps",type=int,choices=(1,2,3),default=1,
                   help="Local historical-loader rate; default unchanged, increase only for monitored trials")
    args=p.parse_args(argv)
    try:
        days_between(args.start,args.end)
    except ValueError as exc:
        p.error(str(exc))
    if args.end>=datetime.now(timezone.utc).date():
        p.error("Use only closed UTC emission dates")
    if (args.recheck or args.single_batch) and not args.apply:
        p.error("--recheck and --single-batch require --apply")
    client=None
    started=None
    try:
        with closing(get_connection()) as conn:
            if args.status:
                conn.set_session(readonly=True)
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
            print(f"BC | {args.start} a {args.end} | "+("SOLO ESTADO" if args.status else
                  "RECONCILIACION" if args.recheck else "CARGA REANUDABLE"),flush=True)
            if args.status:
                return show(RangeResult(read_progress(conn,args.start,args.end),0,0,None))
            company=source_company()
            limiter=CompanyRateLimiters(lambda _:PriorityRateLimiter(TokenBucket(RateLimitConfig(float(args.rps),1))))
            client=build_company_client(company,limiter,RequestPriority.P6_CLIENTS_CONFIG,
                                        connect_timeout=5,read_timeout=20,max_attempts=3)
            started=time.monotonic()
            print(f"LIMITE LOCAL: {args.rps} req/s | presupuesto GET={args.max_gets} "
                  f"| lote={args.max_documents} | "
                  f"{'UN LOTE POR DIA' if args.single_batch else 'MULTIPLES LOTES POR DIA'}",flush=True)
            budget=RangeClient(client,max_seconds=args.max_minutes*60,max_gets=args.max_gets)
            result=run_range(conn,budget,args.start,args.end,max_documents=args.max_documents,
                             recheck=args.recheck,emit=lambda s:print(s,flush=True),
                             single_batch=args.single_batch)
            return show(result)
    except KeyboardInterrupt:
        print("INTERRUMPIDO: conserva transacciones confirmadas; repetir --apply para reanudar.",flush=True)
        return 130
    except Exception as exc:
        print("RANGO NO CERTIFICADO | "+error_label(exc),file=sys.stderr,flush=True)
        return 1
    finally:
        if client is not None:
            stats=client.session.stats
            elapsed=max(0.001,time.monotonic()-started) if started is not None else 0.0
            print(f"API | HTTP={stats.requests} | 429={stats.http_429} | 5xx={stats.http_5xx} "
                  f"| red={stats.network_errors} | segundos={elapsed:.1f} "
                  f"| req/s real={stats.requests/elapsed if elapsed else 0:.2f}",flush=True)
            client.session.close()


if __name__=="__main__":
    raise SystemExit(main())
