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


def voucher_days(conn, now):
    today = now.date()
    yield today
    night = 1 <= now.hour < 6
    recent = today - timedelta(days=1+((now.hour-1)*4+now.minute//15)%7)
    if night and recent >= date(2025,1,1):
        yield recent
    if not night and now.hour < 6:
        return
    with transaction(conn) as cur:
        cur.execute("""SELECT %s::date-i FROM generate_series(1,%s::date-date '2025-01-01') i
            LEFT JOIN bsale_raw.sales_sync_windows w ON w.company_id=3 AND w.office_id=1
              AND w.document_type_id=25 AND w.emission_date=%s::date-i
            WHERE w.status IS DISTINCT FROM 'complete' AND (%s OR i=1)
            ORDER BY w.manifest_checked_at NULLS FIRST,i LIMIT %s""",
            (today,today,today,night,200 if night else 1))
        days = cur.fetchall()
    for day, in days:
        if not night or day != recent:
            yield day


def supplement(conn, client, now):
    if not client.can_continue:
        return 0
    with transaction(conn) as cur:
        cur.execute("SELECT to_regclass('bsale_raw.sales_nc_flags')")
        if not cur.fetchone()[0]:
            print("Comercial | falta migración 083")
            return 1
    client.begin_history(now)
    errors = 0
    try:
        for day in voucher_days(conn, now):
            if not client.can_continue:
                break
            rows = _process_day_locked(conn,client,day,50,drain_day=True,
                                       provisional=day==now.date(),kinds=(25,))
            errors += sum(bool(r["errors"]) for r in rows)
            print(f"VALE | {day} | {rows[0]['complete']}/{rows[0]['expected']}")
            if day == now.date() and client.can_continue:
                sync_notes(conn,client,day,client.history_started)
    except BudgetExceeded:
        pass
    return int(bool(errors) or client.stop_reason not in (None,"BUDGET"))
