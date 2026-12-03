"""Bounded manual range runner; reuses the deployed RAW 013 tables.

No new scheduling or migration. Holds the same company advisory lock as the
single-day pilot for the whole run, committing every short DB transaction.
One shared API/time budget, no concurrency. Previously certified dates are
skipped in resume mode: their coverage is a stored observation, not a fresh
API check. Recheck is explicit and does not replace periodic full refresh.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date,timedelta

from backend.jobs.audit_bsale_sales import COMPANY,OFFICE,TYPES
from backend.services.bsale_raw.sales_sync import (
    BoundedClient,BudgetExceeded,_process_day_locked,company_worker,error_label,transaction,
)

MAX_RANGE_DAYS=366
STOP_HTTP={401,403,429}


class RangeClient(BoundedClient):
    """One run-wide logical GET budget, including all discovery/reconciliation."""
    def __init__(self,client,max_seconds=3600,max_gets=2400,**kwargs):
        super().__init__(client,max_seconds=max_seconds,max_gets=max_gets,**kwargs)
        self.stop_reason=None

    def observe_rate_limit(self):
        # Session stats include HTTP retries, even a 429 followed by success.
        stats=getattr(getattr(self.client,"session",None),"stats",None)
        if stats is not None and getattr(stats,"http_429",0)>0:
            self.stop_reason=self.stop_reason or "HTTP_429_OBSERVED"

    @property
    def can_continue(self):
        self.observe_rate_limit()
        return self.stop_reason is None and self.remaining>0 and self.clock()<self.deadline

    def get_json(self,*args,**kwargs):
        if not self.can_continue:
            self.stop_reason=self.stop_reason or "BUDGET"
            raise BudgetExceeded("Range budget exhausted or stopped")
        try:
            result=super().get_json(*args,**kwargs)
            self.observe_rate_limit()
            return result
        except BudgetExceeded:
            self.stop_reason=self.stop_reason or "BUDGET"
            raise
        except Exception as exc:
            status=getattr(exc,"status",None)
            if status in STOP_HTTP:
                self.stop_reason=f"HTTP_{status}"
            raise


@dataclass(frozen=True)
class DayProgress:
    day:date
    windows:int=0
    complete_windows:int=0
    expected:int=0
    stored:int=0
    pending:int=0
    processing:int=0
    errors:int=0
    blocked:int=0

    @property
    def complete(self):
        return (self.windows==len(TYPES) and self.complete_windows==len(TYPES)
                and self.stored==self.expected and not(self.pending or self.processing or self.errors or self.blocked))


def days_between(start,end):
    n=(end-start).days+1
    if not 1<=n<=MAX_RANGE_DAYS:
        raise ValueError("Range must contain between 1 and 366 days")
    return [start+timedelta(days=i) for i in range(n)]


def read_progress(conn,start,end):
    days=days_between(start,end)
    with transaction(conn) as cur:
        cur.execute("""SELECT w.emission_date,w.document_type_id,w.status,w.expected_count,
            count(q.document_id) FILTER(WHERE q.status='complete'),
            count(q.document_id) FILTER(WHERE q.status='pending'),
            count(q.document_id) FILTER(WHERE q.status='processing'),
            count(q.document_id) FILTER(WHERE q.status='error')
            FROM bsale_raw.sales_sync_windows w
            LEFT JOIN bsale_raw.sales_sync_documents q ON q.window_id=w.id AND q.active
            WHERE w.company_id=%s AND w.office_id=%s AND w.document_type_id=ANY(%s)
                AND w.emission_date BETWEEN %s AND %s
            GROUP BY w.id ORDER BY w.emission_date,w.document_type_id""",
            (COMPANY,OFFICE,list(TYPES),start,end))
        grouped={}
        for day,kind,status,expected,done,pending,processing,errors in cur.fetchall():
            grouped.setdefault(day,[]).append((kind,status,expected,done,pending,processing,errors))
    result=[]
    for day in days:
        rows=grouped.get(day,[])
        valid=sum(status=="complete" and done==expected and not(pending or processing or errors)
                  for kind,status,expected,done,pending,processing,errors in rows)
        result.append(DayProgress(day,len(rows),valid,
            sum(r[2] for r in rows),sum(r[3] for r in rows),sum(r[4] for r in rows),
            sum(r[5] for r in rows),sum(r[6] for r in rows),sum(r[1]=="blocked" for r in rows)))
    return result


def compact_day(row):
    state="OK" if row.complete else ("SIN INVENTARIO" if not row.windows else "PENDIENTE")
    return (f"{row.day.isoformat()} | {state} | docs {row.stored}/{row.expected} "
            f"| tipos {row.complete_windows}/{len(TYPES)} | errores {row.errors} | bloqueos {row.blocked}")


@dataclass(frozen=True)
class RangeResult:
    days:list[DayProgress]
    processed:int
    skipped:int
    stop_reason:str|None

    @property
    def complete(self):
        return all(row.complete for row in self.days) and self.stop_reason is None


def run_range(conn,client,start,end,*,max_documents=50,recheck=False,emit=print,single_batch=False):
    """Drain eligible documents per day within a run-wide budget by default.

    The batch size is not a daily cap unless single_batch is explicitly set.
    Pending/blocked dates remain resumable; document-level failures do not block
    unrelated dates or spin on the same ID. Inventory/DB errors and auth/rate
    limit errors stop the run. No separate HTTP budgets between batches.
    """
    if not 1<=max_documents<=50:
        raise ValueError("Invalid per-day document batch")
    days_between(start,end)
    processed=skipped=0
    stop=None
    with company_worker(conn):
        initial=read_progress(conn,start,end)
        for row in initial:
            if row.complete and not recheck:
                skipped+=1
                continue
            if not client.can_continue:
                stop=client.stop_reason or "BUDGET"
                break
            try:
                _process_day_locked(conn,client,row.day,max_documents,False,emit=emit,
                                    drain_day=not single_batch)
                processed+=1
                current=read_progress(conn,row.day,row.day)[0]
                emit(compact_day(current))
            except BudgetExceeded:
                stop=client.stop_reason or "BUDGET"
                break
            except Exception as exc:
                stop=error_label(exc)
                emit(f"{row.day.isoformat()} | NO CERTIFICADO | {stop}")
                break
            if client.stop_reason:
                stop=client.stop_reason
                break
            if not client.can_continue:
                # Exhaustion between logical GETs may not have raised an
                # exception yet. Report an explicit pause if work remains.
                break
        progress=read_progress(conn,start,end)
        if stop is None and not all(row.complete for row in progress) and not client.can_continue:
            stop=client.stop_reason or "BUDGET"
    return RangeResult(progress,processed,skipped,stop)
