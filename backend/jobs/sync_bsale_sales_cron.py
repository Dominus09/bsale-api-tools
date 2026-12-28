"""One bounded Coolify tick for BC sales. Run every 15 minutes with --apply."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date, timedelta

from backend.db import get_connection
from backend.services.bsale_raw.commercial_sync import supplement
from backend.jobs.audit_bsale_sales import source_company
from backend.services.bsale_raw.core.client import build_company_client
from backend.services.bsale_raw.core.rate_limit import (
    CompanyRateLimiters, PriorityRateLimiter, RateLimitConfig, RequestPriority, TokenBucket,
)
from backend.services.bsale_raw.sales_range import RangeClient, compact_day, read_progress
from backend.services.bsale_raw.sales_sync import (
    BudgetExceeded, SalesWorkerBusy, _process_day_locked, company_worker, error_label, transaction,
)

START = date(2025, 1, 1)
HISTORY_END = date(2026, 12, 31)
DAY = timedelta(days=1)


class CronBudget(RangeClient):
    """One sequential worker, one session, one deadline across all phases."""
    def __init__(self, client, bucket):
        super().__init__(client, max_seconds=600, max_gets=550)
        self.started = self.deadline - 600
        self.bucket = bucket
        self.history_started = False

    def begin_history(self, now):
        if self.history_started or not self.can_continue or not 1 <= now.hour < 6:
            return
        until_six = (now.replace(hour=6, minute=0, second=0, microsecond=0) - now).total_seconds()
        self.deadline = min(self.deadline, self.started + until_six)
        if not self.can_continue:
            return
        # Keep the token balance and all previous GETs, including retries in session stats.
        self.bucket.config = RateLimitConfig(3.0, 1)
        self.remaining += 1100
        self.history_started = True


def plan(conn, now):
    """Use Chilean calendar dates as Bsale emission labels, not UTC instants."""
    today = now.date()
    if today < START:
        raise ValueError("Before historical scope")
    yield today, "HOY"
    if today == START:
        return

    # Early morning: rotate seven closed dates, then fill older holes.
    # Outside this window, catch up yesterday if the overnight job was down.
    if not 1 <= now.hour < 6:
        if now.hour >= 6 and not read_progress(conn, today-DAY, today-DAY)[0].complete:
            yield today-DAY, "CIERRE"
        return

    slot = (now.hour-1)*4 + now.minute//15
    recent = today - DAY * (1 + slot % 7)
    if recent >= START:
        yield recent, "REVISION"

    # Bound only the historical recovery. Live sales continue across New Year.
    end = min(HISTORY_END, today - DAY*8)
    pending = []
    # read_progress accepts at most 366 days.
    first = START
    while first <= end:
        last = min(end, date(first.year, 12, 31))
        pending.extend(r for r in read_progress(conn, first, last) if not r.complete)
        first = last + DAY
    # Prefer normal/resumable work over persistent errors and blocked dates.
    pending.sort(key=lambda r: (bool(r.blocked or r.errors), -r.day.toordinal()))
    for row in pending:
        yield row.day, "HISTORICO"


def tick(conn, budget, now, emit=print):
    """Caller holds the same session lock as manual loads for this whole tick."""
    issues = False
    for day, mode in plan(conn, now):
        if not budget.can_continue:
            break
        if mode == "HISTORICO" and not budget.history_started:
            budget.begin_history(now)
            if not budget.can_continue:
                break
            emit(f"HISTORICO | limite local={budget.bucket.config.requests_per_second:g} req/s"
                 f" | GET restantes={budget.remaining}")
        try:
            _process_day_locked(conn, budget, day, 50, drain_day=True,
                                provisional=mode == "HOY")
        except BudgetExceeded:
            break
        row = read_progress(conn, day, day)[0]
        emit(f"{mode} | {compact_day(row)}")
        issues |= bool(row.errors or row.blocked)
        if budget.stop_reason:
            break
    if not budget.can_continue:
        emit(f"PAUSA | {budget.stop_reason or 'BUDGET'}")
    return int(issues or budget.stop_reason not in (None, "BUDGET"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--apply", action="store_true", required=True)
    parser.add_argument(
        "--manual-history", action="store_true",
        help="Procesa solo fechas pendientes de boletas manuales (tipo 10) de BC, "
             "desde 2025 hasta ayer. Repite el comando para continuar por lotes.",
    )
    args = parser.parse_args(argv)
    try:
        with closing(get_connection()) as conn:
            with transaction(conn) as cur:
                cur.execute("SELECT current_database(), clock_timestamp() AT TIME ZONE 'America/Santiago'")
                database, now = cur.fetchone()
                if database != "analytics":
                    raise RuntimeError("Unexpected database")
            with company_worker(conn):
                source = source_company()
                bucket = TokenBucket(RateLimitConfig(1.0, 1))
                limiters = CompanyRateLimiters(lambda _: PriorityRateLimiter(bucket))
                client = build_company_client(source, limiters, RequestPriority.P6_CLIENTS_CONFIG,
                                              connect_timeout=5, read_timeout=20, max_attempts=2)
                with closing(client.session):
                    try:
                        budget = CronBudget(client, bucket)
                        if args.manual_history:
                            return supplement(conn, budget, now, manual_history=True)
                        fiscal = tick(conn, budget, now)
                        return fiscal | supplement(conn, budget, now)
                    finally:
                        stats = client.session.stats
                        print(f"BC | HTTP={stats.requests} | 429={stats.http_429} | 5xx={stats.http_5xx}")
    except SalesWorkerBusy:
        print("BC | OMITIDO | otro proceso de ventas activo")
        if args.manual_history:
            print("BC | Repite el comando cuando termine el proceso activo.")
            return 1
        return 0
    except Exception as exc:
        print(f"BC | ERROR | {error_label(exc)}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
