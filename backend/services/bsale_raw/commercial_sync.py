"""Complemento BC. Mismo bloqueo, plazo y límite HTTP del cron fiscal."""
from datetime import date, timedelta

from backend.jobs.probe_bsale_sales import API
from backend.services.bsale_raw.core.registry import optional_relation_id
from backend.services.bsale_raw.core.snapshot import fetch_snapshot
from backend.services.bsale_raw.sales_sync import (
    BudgetExceeded, _process_day_locked, transaction, error_label,
)


def flags(client, doc):
    snap = fetch_snapshot(client, f"{API}/returns.json",
                          params={"creditnoteid": doc, "officeid": 1}, max_pages=2)
    if len(snap.items) != 1:
        return None, None
    row = snap.items[0].payload
    if (optional_relation_id(row.get("credit_note")) != doc
            or optional_relation_id(row.get("office")) != 1):
        return None, None
    pair = [str(row.get(k)).lower() for k in ("priceAdjustment", "editTexts")]
    if any(v not in ("0", "1", "false", "true") for v in pair):
        return None, None
    return tuple(v in ("1", "true") for v in pair)


def sync_notes(conn, client, today, night):
    with transaction(conn) as cur:
        cur.execute("""SELECT d.bsale_id,d.version_hash
            FROM bsale_raw.documents d LEFT JOIN bsale_raw.sales_nc_flags n
            ON n.company_id=d.company_id AND n.office_id=d.office_id
              AND n.document_id=d.bsale_id AND n.version_hash=d.version_hash
            WHERE d.company_id=3 AND d.office_id=1 AND d.document_type_id=9
              AND d.state=0 AND d.missing_since IS NULL AND d.version_hash IS NOT NULL
              AND d.emission_date BETWEEN %s AND %s
              AND (n.document_id IS NULL OR
                   (n.price_adjustment IS NULL AND n.checked_at < now()-interval '1 day'))
            ORDER BY n.checked_at NULLS FIRST,d.emission_date DESC,d.bsale_id LIMIT %s""",
            (date(2025,1,1) if night else today-timedelta(days=7), today, 300 if night else 20))
        pending = cur.fetchall()
    checked = unknown = 0
    for doc, version in pending:
        if not client.can_continue:
            break
        try:
            price, texts = flags(client, doc)
        except BudgetExceeded:
            break
        except Exception as exc:
            print("NC | consulta pendiente |", error_label(exc))
            if client.stop_reason:
                break
            price = texts = None
        with transaction(conn) as cur:
            cur.execute("""INSERT INTO bsale_raw.sales_nc_flags
                (company_id,office_id,document_id,version_hash,price_adjustment,edit_texts)
                VALUES (3,1,%s,%s,%s,%s)
                ON CONFLICT (company_id,office_id,document_id) DO UPDATE
                SET version_hash=excluded.version_hash,price_adjustment=excluded.price_adjustment,
                    edit_texts=excluded.edit_texts,checked_at=now()""", (doc,version,price,texts))
        checked += 1
        unknown += int(price is None)
    print(f"NC | revisadas={checked} | sin confirmar={unknown}")


START = date(2025, 1, 1)
LABELS = {25: "VALE", 10: "BOLETA MANUAL"}


def pending_days(conn, today, kinds, *, night, exclude=None):
    """One independent checkpoint per date and type. Never reopen a closed
    voucher window just because the manual receipt inventory is missing."""
    with transaction(conn) as cur:
        cur.execute("""SELECT %s::date-i AS day,k.kind
            FROM generate_series(1,%s::date-date '2025-01-01') i
            CROSS JOIN unnest(%s::int[]) k(kind)
            LEFT JOIN bsale_raw.sales_sync_windows w ON w.company_id=3 AND w.office_id=1
              AND w.document_type_id=k.kind AND w.emission_date=%s::date-i
            WHERE w.status IS DISTINCT FROM 'complete' AND (%s OR i=1)
              AND %s::date-i IS DISTINCT FROM %s::date
            ORDER BY (i<=7) DESC,w.manifest_checked_at NULLS FIRST,day,k.kind LIMIT 200""",
            (today, today, list(kinds), today, night, today, exclude))
        return cur.fetchall()


def commercial_days(conn, now, kinds, *, manual_history=False):
    today = now.date()
    if today < START:
        raise ValueError("Before historical scope")
    if manual_history:
        yield from pending_days(conn, today, (10,), night=True)
        return
    for kind in kinds:
        yield today, kind
    night = 1 <= now.hour < 6
    recent = None
    if night:
        recent = today - timedelta(days=1+((now.hour-1)*4+now.minute//15)%7)
        if recent >= START:
            for kind in kinds:
                yield recent, kind
    elif now.hour < 6:
        return
    yield from pending_days(conn, today, kinds, night=night, exclude=recent)


def supplement(conn, client, now, *, manual_history=False):
    if not client.can_continue:
        return 0
    with transaction(conn) as cur:
        cur.execute("""SELECT to_regclass('bsale_raw.sales_nc_flags'),
                              to_regclass('bsale_raw.sales_report_precision')""")
        flags_table, precision_table = cur.fetchone()
        if not flags_table:
            print("Comercial | falta migración 083")
            return 1
        # Only enable type 10 after the voucher view understands manual receipts.
        if precision_table:
            cur.execute("""SELECT EXISTS (SELECT 1 FROM bsale_raw.document_types
                WHERE company_id=3 AND bsale_id=10 AND missing_since IS NULL
                AND upper(trim(payload->>'name'))='BOLETA MANUAL'
                AND payload->>'use'='0' AND payload->>'isSalesNote' IN ('0','false'))""")
            ready = cur.fetchone()[0]
        else:
            ready = False
    if not ready:
        print("Comercial | revisar migración 084 y catálogo de boleta manual (10)")
        if manual_history:
            return 1
    client.begin_history(now)
    errors = not ready
    kinds = tuple(LABELS) if ready else (25,)
    try:
        for day, kind in commercial_days(conn, now, kinds, manual_history=manual_history):
            if not client.can_continue:
                break
            row, = _process_day_locked(conn, client, day, 50, drain_day=True,
                                       provisional=day == now.date(), kinds=(kind,))
            errors |= bool(row["errors"] or row["status"] == "blocked")
            print(f"{LABELS[kind]} | {day} | {row['complete']}/{row['expected']} | {row['status']}")
            if kind == 25 and day == now.date() and client.can_continue:
                sync_notes(conn, client, day, client.history_started)
    except BudgetExceeded:
        pass
    if manual_history:
        with transaction(conn) as cur:
            cur.execute("""SELECT count(*) FROM bsale_raw.sales_sync_windows
                WHERE company_id=3 AND office_id=1 AND document_type_id=10 AND status='complete'
                AND emission_date >= %s AND emission_date < %s""", (START, now.date()))
            pending = (now.date()-START).days - cur.fetchone()[0]
        print(f"BOLETA MANUAL | días pendientes hasta ayer={pending}")
    return int(errors or client.stop_reason not in (None, "BUDGET"))
