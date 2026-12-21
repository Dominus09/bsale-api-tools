"""Manual, resumable BC sales pilot. No legacy, stock, OC or existing cron writes.

Single database session holds a company advisory lock, but commits each short
transaction before HTTP. If killed, the DB releases the session lock; the next
worker resets interrupted claims. No reconnect while processing. Raw bundle,
sales tax extension, change log and queue completion commit atomically.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import date
import time
import traceback
from typing import Any

from psycopg2.extras import Json, execute_values

from backend.jobs.audit_bsale_sales import COMPANY, OFFICE, TYPES, Header, inventory
from backend.jobs.probe_bsale_sales import get_bundle,HeaderChangedDuringFetch
from backend.services.bsale_raw.core.document_engine import document_pipeline_spec
from backend.services.bsale_raw.core.document_version import DocumentVersion
from backend.services.bsale_raw.core.models import payload_hash
from backend.services.bsale_raw.core.store import PgRawTx, advisory_lock_keys
from backend.services.bsale_raw.core.snapshot import SnapshotValidationError

MAX_LOGICAL_GETS=350
MAX_WINDOW_DOCS=250  # Pilot safeguard: larger days require partitioned verification.


class SalesWorkerBusy(RuntimeError):
    """Another session owns the sales lock."""


class WindowTooLarge(RuntimeError):
    pass


class BudgetExceeded(RuntimeError):
    pass


class BoundedClient:
    """Bound logical GETs and start of requests. HTTP retries have their own bounds."""
    def __init__(self,client,max_seconds=480,max_gets=MAX_LOGICAL_GETS,clock=time.monotonic):
        self.client=client
        self.clock=clock
        self.deadline=clock()+max_seconds
        self.remaining=max_gets

    def get_json(self,*args,**kwargs):
        if self.remaining<=0 or self.clock()>=self.deadline:
            raise BudgetExceeded("Logical request/time budget exhausted")
        self.remaining-=1
        return self.client.get_json(*args,**kwargs)


def error_label(exc):
    status=getattr(exc,"status",None)
    # No exception body, SQL error details, PII or secrets.
    label=type(exc).__name__+(f" HTTP={status}" if isinstance(status,int) else "")
    if isinstance(exc,HeaderChangedDuringFetch):
        label+=f" campos={exc.safe_fields} otros={exc.other_count}"
    # Source-code stage only, never exception messages or untrusted payloads.
    known={"snapshot.py","document_bundle.py","probe_bsale_sales.py","sales_sync.py"}
    for frame in reversed(traceback.extract_tb(exc.__traceback__)):
        name=frame.filename.rsplit("/",1)[-1]
        if name in known:
            return f"{label} [{name}:{frame.name}:{frame.lineno}]"
    return label


def sales_hash(base_hash,tax_rows):
    return payload_hash({"base_version_hash":base_hash,
                         "taxes":sorted(tax_rows,key=lambda x:(int(x["id"]),payload_hash(x)))})


@contextmanager
def transaction(conn):
    with conn,conn.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout = '5s'")
        cur.execute("SET LOCAL statement_timeout = '30s'")
        yield cur


@contextmanager
def company_worker(conn):
    if conn.autocommit:
        raise RuntimeError("Worker needs explicit transaction boundaries")
    keys=advisory_lock_keys(COMPANY,"sales_history","single_worker")
    with transaction(conn) as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s,%s)",keys)
        if not cur.fetchone()[0]:
            raise SalesWorkerBusy("Sales worker already active")
    try:
        yield
    finally:
        # On broken connection PostgreSQL has already released the lock.
        if not conn.closed:
            try:
                with transaction(conn) as cur:
                    cur.execute("SELECT pg_advisory_unlock(%s,%s)",keys)
            except Exception:
                conn.close()


def validate_manifest(headers):
    if len(headers)>MAX_WINDOW_DOCS:
        raise WindowTooLarge('Pilot window requires subdivision')
    for key,h in headers.items():
        if key!=h.id or key<=0 or h.state not in (0,1) or h.amount is None or not h.amount.is_finite():
            raise SnapshotValidationError("Inventory has missing or invalid mandatory header fields")


def prepare_window(conn,day,kind,headers,refresh=False):
    """Persist whole manifest and invalidate certification atomically on change."""
    validate_manifest(headers)
    with transaction(conn) as cur:
        cur.execute("""INSERT INTO bsale_raw.sales_sync_windows
            (company_id,office_id,document_type_id,emission_date,expected_count)
            VALUES(%s,%s,%s,%s,%s)
            ON CONFLICT(company_id,office_id,document_type_id,emission_date) DO NOTHING""",
            (COMPANY,OFFICE,kind,day,len(headers)))
        cur.execute("""SELECT id FROM bsale_raw.sales_sync_windows
            WHERE company_id=%s AND office_id=%s AND document_type_id=%s AND emission_date=%s FOR UPDATE""",
            (COMPANY,OFFICE,kind,day))
        wid=cur.fetchone()[0]
        cur.execute("""SELECT document_id,expected_state,expected_client_id,expected_amount
            FROM bsale_raw.sales_sync_documents WHERE window_id=%s AND active""",(wid,))
        previous={r[0]:Header(*r) for r in cur.fetchall()}
        changed=previous!=headers
        if changed or refresh:
            # Preserve unchanged active documents, including their completed versions
            # and retry history. Removed IDs remain visible but inactive; reappearance
            # must be fetched again. Explicit refresh intentionally reloads everything.
            cur.execute("""UPDATE bsale_raw.sales_sync_documents SET active=false
                WHERE window_id=%s AND active AND document_id<>ALL(%s::bigint[])""",
                (wid,list(headers)))
            reload=[h for h in headers.values() if refresh or previous.get(h.id)!=h]
            if reload:
                execute_values(cur,"""INSERT INTO bsale_raw.sales_sync_documents
                    (window_id,document_id,expected_state,expected_client_id,expected_amount)
                    VALUES %s ON CONFLICT(window_id,document_id) DO UPDATE SET active=true,
                    expected_state=EXCLUDED.expected_state,expected_client_id=EXCLUDED.expected_client_id,
                    expected_amount=EXCLUDED.expected_amount,status='pending',attempts=0,
                    last_attempt_at=NULL,retry_at=NULL,last_error=NULL,version_hash=NULL,completed_at=NULL""",
                    [(wid,h.id,h.state,h.client_id,h.amount) for h in reload],page_size=250)
        # A previously interrupted claim cannot have a surviving worker using the same session lock.
        cur.execute("""UPDATE bsale_raw.sales_sync_documents SET status='pending',retry_at=NULL
            WHERE window_id=%s AND active AND status='processing'""",(wid,))
        cur.execute("""UPDATE bsale_raw.sales_sync_windows SET expected_count=%s,status='loading',
            generation=generation+%s,manifest_checked_at=clock_timestamp(),completed_at=NULL,last_error=NULL
            WHERE id=%s""",(len(headers),int(changed or refresh),wid))
        return wid


def claim(conn,day,exclude_ids=(),kinds=TYPES):
    with transaction(conn) as cur:
        cur.execute("""SELECT q.window_id,w.document_type_id,q.document_id,q.expected_state,
                q.expected_client_id,q.expected_amount
            FROM bsale_raw.sales_sync_documents q JOIN bsale_raw.sales_sync_windows w ON w.id=q.window_id
            WHERE w.company_id=%s AND w.office_id=%s AND w.emission_date=%s AND w.document_type_id=ANY(%s)
            AND w.status='loading' AND q.active AND q.status IN ('pending','error')
            AND (q.retry_at IS NULL OR q.retry_at<=clock_timestamp())
            AND NOT (q.document_id=ANY(%s::bigint[]))
            ORDER BY q.attempts,w.document_type_id,q.document_id
            LIMIT 1 FOR UPDATE OF q""",(COMPANY,OFFICE,day,list(kinds),list(exclude_ids)))
        row=cur.fetchone()
        if row is None:
            return None
        wid,kind,*parts=row
        cur.execute("""UPDATE bsale_raw.sales_sync_documents SET status='processing',
            attempts=attempts+1,last_attempt_at=clock_timestamp(),last_error=NULL,retry_at=NULL
            WHERE window_id=%s AND document_id=%s""",(wid,parts[0]))
        return wid,kind,Header(*parts)


def fail_claim(conn,wid,doc_id,exc):
    with transaction(conn) as cur:
        if isinstance(exc,BudgetExceeded):
            cur.execute("""UPDATE bsale_raw.sales_sync_documents SET status='pending'
                WHERE window_id=%s AND document_id=%s AND status='processing'""",(wid,doc_id))
        else:
            cur.execute("""UPDATE bsale_raw.sales_sync_documents SET status='error',last_error=%s,
                retry_at=clock_timestamp()+ make_interval(secs=>LEAST(3600,60*power(2,LEAST(attempts,6)))::integer)
                WHERE window_id=%s AND document_id=%s AND status='processing'""",
                (error_label(exc),wid,doc_id))


def save_bundle(conn,wid,kind,expected,day,bundle,tax_rows):
    if (bundle.company_id!=COMPANY or bundle.office_id!=OFFICE or bundle.document_type_id!=kind
        or bundle.document_id!=expected.id or bundle.typed.get("emission_date")!=day
        or bundle.typed.get("state")!=expected.state or bundle.typed.get("client_id")!=expected.client_id
        or bundle.typed.get("total_amount")!=expected.amount):
        raise SnapshotValidationError("Bundle outside manifest scope")
    tax_payload=[tax_rows[k] for k in sorted(tax_rows)]
    full_hash=sales_hash(bundle.version_hash,tax_payload)
    spec,children=document_pipeline_spec("documents")
    with transaction(conn) as cur:
        cur.execute("""SELECT q.expected_state,q.expected_client_id,q.expected_amount
            FROM bsale_raw.sales_sync_documents q JOIN bsale_raw.sales_sync_windows w ON w.id=q.window_id
            WHERE q.window_id=%s AND q.document_id=%s AND q.active AND q.status='processing'
            AND w.company_id=%s AND w.office_id=%s AND w.document_type_id=%s AND w.emission_date=%s
            AND w.status='loading' FOR UPDATE OF q""",(wid,expected.id,COMPANY,OFFICE,kind,day))
        row=cur.fetchone()
        if row!=(expected.state,expected.client_id,expected.amount):
            raise RuntimeError("Claim no longer current")
        tx=PgRawTx(cur)
        stored=tx.lock_document(spec,children,COMPANY,expected.id)
        if stored.header_exists:
            cur.execute("""SELECT document_type_id,office_id,emission_date FROM bsale_raw.documents
                WHERE company_id=%s AND bsale_id=%s""",(COMPANY,expected.id))
            if cur.fetchone()!=(kind,OFFICE,day) or stored.pending:
                raise RuntimeError("Existing RAW document scope or stock workflow conflict")
            if stored.api_fetched_at and stored.api_fetched_at>bundle.api_fetched_at:
                raise RuntimeError("Newer RAW version exists")
        cur.execute("""SELECT sales_version_hash,api_fetched_at FROM bsale_raw.sales_document_meta
            WHERE company_id=%s AND document_id=%s FOR UPDATE""",(COMPANY,expected.id))
        prior=cur.fetchone()
        if prior and prior[1]>bundle.api_fetched_at:
            raise RuntimeError("Newer sales version exists")
        if not tx.upsert_document(spec,bundle,sync_run_id=None,last_source="WINDOW_RECONCILE"):
            raise RuntimeError("RAW upsert rejected by freshness guard")
        for name,child_spec in children.items():
            tx.replace_document_children(child_spec,name,bundle,sync_run_id=None,last_source="WINDOW_RECONCILE")
        cur.execute("""INSERT INTO bsale_raw.sales_document_meta
            (company_id,document_id,base_version_hash,sales_version_hash,details_count,references_count,
             sellers_count,attributes_count,taxes_count,taxes_payload,api_fetched_at)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT(company_id,document_id) DO UPDATE SET
            base_version_hash=EXCLUDED.base_version_hash,sales_version_hash=EXCLUDED.sales_version_hash,
            details_count=EXCLUDED.details_count,references_count=EXCLUDED.references_count,
            sellers_count=EXCLUDED.sellers_count,attributes_count=EXCLUDED.attributes_count,
            taxes_count=EXCLUDED.taxes_count,taxes_payload=EXCLUDED.taxes_payload,
            api_fetched_at=EXCLUDED.api_fetched_at,verified_at=clock_timestamp()
            WHERE sales_document_meta.api_fetched_at<=EXCLUDED.api_fetched_at RETURNING sales_version_hash""",
            (COMPANY,expected.id,bundle.version_hash,full_hash,len(bundle.details),len(bundle.references),
             len(bundle.sellers),len(bundle.attributes),len(tax_payload),Json(tax_payload),bundle.api_fetched_at))
        if cur.fetchone() is None:
            raise RuntimeError("Sales metadata freshness guard rejected")
        if not prior or prior[0]!=full_hash:
            cur.execute("""INSERT INTO bsale_raw.sales_document_change_log
                (company_id,document_id,previous_sales_version_hash,sales_version_hash,observed_at)
                VALUES(%s,%s,%s,%s,%s)""",(COMPANY,expected.id,prior[0] if prior else None,
                                           full_hash,bundle.api_fetched_at))
        cur.execute("""UPDATE bsale_raw.sales_sync_documents SET status='complete',version_hash=%s,
            completed_at=clock_timestamp(),retry_at=NULL,last_error=NULL
            WHERE window_id=%s AND document_id=%s AND status='processing' AND active""",
            (full_hash,wid,expected.id))
        if cur.rowcount!=1:
            raise RuntimeError("Queue completion did not update exactly one row")
    # No OC change log or stock refresh. Sales version log above includes taxes.


def status_rows(conn,day,kinds=TYPES):
    with transaction(conn) as cur:
        cur.execute("""SELECT w.document_type_id,w.status,w.expected_count,
            count(q.document_id) FILTER(WHERE q.status='complete'),
            count(q.document_id) FILTER(WHERE q.status='pending'),
            count(q.document_id) FILTER(WHERE q.status='processing'),
            count(q.document_id) FILTER(WHERE q.status='error'),w.last_error
            FROM bsale_raw.sales_sync_windows w LEFT JOIN bsale_raw.sales_sync_documents q
            ON q.window_id=w.id AND q.active
            WHERE w.company_id=%s AND w.office_id=%s AND w.emission_date=%s AND w.document_type_id=ANY(%s)
            GROUP BY w.id ORDER BY w.document_type_id""",(COMPANY,OFFICE,day,list(kinds)))
        keys=("kind","status","expected","complete","pending","processing","errors","last_error")
        return [dict(zip(keys,r)) for r in cur.fetchall()]


def verify_stored_document(cur,wid,expected,kind,day):
    """Verify persisted payload hashes/counts across all five base parts and taxes."""
    cur.execute("""SELECT d.state,d.client_id,d.total_amount,d.payload,d.payload_hash,d.version_hash,
            d.details_complete,d.details_count,d.attributes_payload,d.api_fetched_at,
            m.base_version_hash,m.sales_version_hash,m.details_count,m.references_count,m.sellers_count,
            m.attributes_count,m.taxes_count,m.taxes_payload,m.api_fetched_at,q.version_hash,q.status
        FROM bsale_raw.documents d JOIN bsale_raw.sales_document_meta m
          ON m.company_id=d.company_id AND m.document_id=d.bsale_id
        JOIN bsale_raw.sales_sync_documents q ON q.window_id=%s AND q.document_id=d.bsale_id AND q.active
        WHERE d.company_id=%s AND d.office_id=%s AND d.document_type_id=%s AND d.emission_date=%s
          AND d.bsale_id=%s AND d.missing_since IS NULL""",(wid,COMPANY,OFFICE,kind,day,expected.id))
    row=cur.fetchone()
    if not row:
        return False
    (state,client,amount,header,header_hash,base_hash,complete,detail_count,attrs,fetched,
     meta_base,full_hash,nd,nr,ns,na,nt,taxes,meta_fetched,queue_hash,status)=row
    if ((state,client,amount)!=(expected.state,expected.client_id,expected.amount)
        or not complete or detail_count!=nd or base_hash!=meta_base or fetched!=meta_fetched
        or status!="complete" or full_hash!=queue_hash or payload_hash(header)!=header_hash
        or not isinstance(attrs,dict) or not isinstance(attrs.get("items"),list)
        or attrs.get("count")!=na or len(attrs["items"])!=na or not isinstance(taxes,list)
        or len(taxes)!=nt):
        return False
    # Table names are fixed constants, not user input.
    children={}
    for name,table,key,count in (("details","document_details","bsale_id",nd),
                                ("references","document_references","bsale_id",nr),
                                ("sellers","document_sellers","user_id",ns)):
        cur.execute(f"""SELECT {key},payload,payload_hash,document_version_hash
            FROM bsale_raw.{table} WHERE company_id=%s AND document_id=%s""",(COMPANY,expected.id))
        rows=cur.fetchall()
        if len(rows)!=count or any(
            version!=base_hash or payload_hash(p)!=h or int(p.get("id",-1))!=identity
            for identity,p,h,version in rows
        ):
            return False
        children[name]=[r[1] for r in rows]
    version=DocumentVersion(header=header,details=children["details"],references=children["references"],
                           sellers=children["sellers"],attributes=attrs["items"])
    return version.version_hash==base_hash and sales_hash(base_hash,taxes)==full_hash


def finish_window(conn,wid,day,kind,headers):
    """Certify only if exact manifest, raw IDs and all stored versions agree.
    Never erase or silently mark missing a RAW document that disappeared from the API.
    """
    with transaction(conn) as cur:
        cur.execute("""SELECT bsale_id FROM bsale_raw.documents WHERE company_id=%s AND office_id=%s
            AND document_type_id=%s AND emission_date=%s AND missing_since IS NULL""",(COMPANY,OFFICE,kind,day))
        raw_ids={r[0] for r in cur.fetchall()}
        cur.execute("""SELECT document_id,expected_state,expected_client_id,expected_amount,status
            FROM bsale_raw.sales_sync_documents WHERE window_id=%s AND active""",(wid,))
        rows=cur.fetchall()
        manifest={r[0]:Header(*r[:4]) for r in rows}
        if manifest!=headers or any(r[4]!="complete" for r in rows):
            return False
        bad=[]
        if raw_ids==headers.keys():
            for expected in headers.values():
                try:
                    ok=verify_stored_document(cur,wid,expected,kind,day)
                except (TypeError,ValueError,KeyError,AttributeError):
                    ok=False
                if not ok:
                    bad.append(expected.id)
        else:
            bad=sorted(headers.keys()-raw_ids)
        if bad:
            cur.execute("""UPDATE bsale_raw.sales_sync_documents SET status='pending',version_hash=NULL,
                completed_at=NULL,retry_at=NULL,last_error='STORED_VERSION_MISMATCH'
                WHERE window_id=%s AND document_id=ANY(%s) AND active""",(wid,bad))
        if bad or raw_ids!=headers.keys():
            cur.execute("""UPDATE bsale_raw.sales_sync_windows SET status='blocked',completed_at=NULL,
                last_error=%s WHERE id=%s""",("RAW_ID_SET_MISMATCH" if raw_ids!=headers.keys() else
                                             "STORED_VERSION_MISMATCH",wid))
            return False
        cur.execute("""UPDATE bsale_raw.sales_sync_windows SET status='complete',completed_at=clock_timestamp(),
            manifest_checked_at=clock_timestamp(),last_error=NULL WHERE id=%s""",(wid,))
        return True


def fetch_stable_bundle(client,day,kind,expected,emit=None):
    """Retry the ENTIRE observation once, only for end-of-fetch header drift.
    The original manifest is still required. Never reuse children of a rejected
    observation. Both attempts share the caller's request/time budget.
    """
    try:
        return get_bundle(client,day,kind,expected)
    except HeaderChangedDuringFetch as exc:
        if emit:
            emit(f"{day} | DOC {expected.id} | REINTENTO CABECERA | {error_label(exc)}")
        time.sleep(1)
        return get_bundle(client,day,kind,expected)


def process_day(conn,client,day,max_documents=25,refresh=False,*,emit=None):
    """Manual pilot; one company lock, one closed day."""
    with company_worker(conn):
        return _process_day_locked(conn,client,day,max_documents,refresh,emit=emit)


def _process_day_locked(conn,client,day,max_documents=25,refresh=False,*,emit=None,drain_day=False,provisional=False,kinds=TYPES):
    """Internal worker. Caller MUST hold company_worker on this connection.

    The pilot retains a hard per-call document cap. The range runner may drain
    every eligible ID in the discovered manifest, in logical batches of at
    most max_documents, using the same HTTP budget, lock and short transactions.
    Each ID is claimed at most once per day/pass, even if retry_at expires.
    A failed or newly changed manifest remains visible for a subsequent pass.
    """
    if not 1<=max_documents<=50:
        raise ValueError("Document batch outside pilot limits")
    manifests={}
    if emit:
        emit(f"{day} | INVENTARIO API")
    for kind in kinds:
        headers,_=inventory(client,day,kind)
        wid=prepare_window(conn,day,kind,headers,refresh)
        manifests[kind]=(wid,headers)
    if emit:
        emit(f"{day} | INVENTARIO LISTO | docs={sum(len(h) for _,h in manifests.values())}")
    attempted=0
    seen=set()
    discovered=sum(len(h) for _,h in manifests.values())
    attempt_limit=discovered if drain_day else min(max_documents,discovered)
    while attempted<attempt_limit:
        # Do not claim a document if the run-wide budget is already exhausted.
        if not getattr(client,"can_continue",True):
            break
        task=claim(conn,day,seen,kinds)
        if task is None:
            break
        wid,kind,expected=task
        seen.add(expected.id)
        attempted+=1
        batch=(attempted-1)//max_documents+1
        in_batch=(attempted-1)%max_documents+1
        if emit:
            if in_batch==1:
                emit(f"{day} | LOTE {batch} | total intentados antes={attempted-1} | inventario={discovered}")
            emit(f"{day} | DOC {expected.id} | tipo={kind} | lote {batch} {in_batch}/{max_documents} | intentados dia={attempted}")
        try:
            bundle,taxes=fetch_stable_bundle(client,day,kind,expected,emit)
            save_bundle(conn,wid,kind,expected,day,bundle,taxes)
        except Exception as exc:
            fail_claim(conn,wid,expected.id,exc)
            if emit:
                emit(f"{day} | DOC {expected.id} | PENDIENTE | {error_label(exc)}")
            if isinstance(exc,BudgetExceeded) or getattr(exc,"status",None) in (401,403,429):
                return status_rows(conn,day,kinds)
        else:
            if emit:
                emit(f"{day} | DOC {expected.id} | GUARDADO")
    if provisional:
        # An intraday snapshot must never certify an open date.
        return status_rows(conn,day,kinds)
    if emit:
        emit(f"{day} | CONCILIACION FINAL")
    for row in status_rows(conn,day,kinds):
        kind=row["kind"]
        if row["complete"]!=row["expected"] or row["pending"] or row["processing"] or row["errors"]:
            continue
        wid,original=manifests[kind]
        try:
            latest,_=inventory(client,day,kind)
        except BudgetExceeded:
            break
        if latest!=original:
            prepare_window(conn,day,kind,latest)
            continue
        finish_window(conn,wid,day,kind,latest)
    return status_rows(conn,day,kinds)
