from contextlib import nullcontext
from datetime import date, datetime, timedelta
from unittest import TestCase
from unittest.mock import MagicMock, patch

from backend.jobs import sync_bsale_sales_cron as cron
from backend.services.bsale_raw.sales_range import DayProgress, RangeClient


class CronTests(TestCase):
    now = datetime(2026, 12, 15, 1)
    today = now.date()

    @patch.object(cron, "read_progress")
    def test_local_date_and_catch_up(self, read):
        read.return_value = [DayProgress(self.today - cron.DAY, 3, 3)]
        self.assertEqual(list(cron.plan(None, self.now.replace(hour=23))), [(self.today, "HOY")])
        read.return_value = [DayProgress(self.today - cron.DAY)]
        self.assertEqual(list(cron.plan(None, self.now.replace(hour=8)))[1],
                         (date(2026, 12, 14), "CIERRE"))
        self.assertEqual(list(cron.plan(None, datetime(2025, 1, 1, 1))), [(cron.START, "HOY")])

    @patch.object(cron, "read_progress")
    def test_rotation_and_priorities(self, read):
        read.side_effect = lambda conn, start, end: [] if start.year == 2025 else [DayProgress(date(2026, 11, 1), 3, 3),
                             DayProgress(date(2026, 10, 1), blocked=1),
                             DayProgress(date(2026, 9, 1))]
        for i in range(7):
            steps = list(cron.plan(None, self.now + timedelta(minutes=i*15)))
            self.assertEqual(steps, [(self.today, "HOY"), (self.today-cron.DAY*(i+1), "REVISION"),
                                     (date(2026, 9, 1), "HISTORICO"), (date(2026, 10, 1), "HISTORICO")])
        read.assert_called_with(None, date(2026, 1, 1), self.today-cron.DAY*8)

    @patch.object(cron, "read_progress")
    @patch.object(cron, "_process_day_locked")
    def test_no_new_request_after_budget_or_rate_limit(self, process, read):
        read.return_value = [DayProgress(self.today)]
        for reason, code in [("BUDGET", 0), ("HTTP_429_OBSERVED", 1), ("HTTP_401", 1)]:
            budget = RangeClient(object())
            def stop(*args, **kwargs):
                budget.stop_reason = reason
            process.side_effect = stop
            self.assertEqual(cron.tick(None, budget, self.now, emit=lambda _: None), code)
            process.assert_called_once_with(None, budget, self.today, 50, drain_day=True, provisional=True)
            process.reset_mock()

    @patch.object(cron, "source_company")
    @patch.object(cron, "company_worker", side_effect=cron.SalesWorkerBusy)
    @patch.object(cron, "transaction")
    @patch.object(cron, "get_connection")
    def test_busy_skips_before_token_or_http(self, connect, transaction, worker, source):
        cur = MagicMock()
        cur.fetchone.return_value = ("analytics", self.now)
        transaction.return_value = nullcontext(cur)
        self.assertEqual(cron.main(["--apply"]), 0)
        source.assert_not_called()
        connect.return_value.close.assert_called_once()

    @patch.object(cron, "read_progress")
    def test_only_2025_and_2026_history_but_live_sales_continue(self, read):
        def all_missing(conn, start, end):
            return [DayProgress(start + cron.DAY*i) for i in range((end-start).days+1)]
        read.side_effect = all_missing
        steps = list(cron.plan(None, datetime(2027, 1, 8, 1)))
        self.assertEqual(steps[:2], [(date(2027, 1, 8), "HOY"), (date(2027, 1, 7), "REVISION")])
        self.assertEqual(steps[2:], [(date(2026, 12, 31)-i*cron.DAY, "HISTORICO")
                                     for i in range(730)])
        self.assertEqual(read.call_count, 2)
        for call in read.call_args_list:
            _, start, end = call.args
            self.assertLessEqual((end-start).days, 365)

    @patch.object(cron, "read_progress", return_value=[])
    def test_december_31_transitions_from_live_to_review_to_history(self, read):
        day = date(2026, 12, 31)
        self.assertEqual(list(cron.plan(None, datetime(2026, 12, 31, 1)))[0], (day, "HOY"))
        read.assert_called_with(None, date(2026, 1, 1), day-8*cron.DAY)
        self.assertEqual(list(cron.plan(None, datetime(2027, 1, 1, 1)))[1], (day, "REVISION"))
        read.assert_called_with(None, date(2026, 1, 1), day-7*cron.DAY)
        list(cron.plan(None, datetime(2028, 2, 1, 2)))
        read.assert_called_with(None, date(2026, 1, 1), day)

    @patch.object(cron, "read_progress")
    @patch.object(cron, "_process_day_locked")
    def test_history_only_accelerates_once_and_shares_budget(self, process, read):
        bucket = cron.TokenBucket(cron.RateLimitConfig(1, 1))
        budget = cron.CronBudget(object(), bucket)
        deadline = budget.deadline
        rows = [DayProgress(date(2026, 9, d)) for d in (1, 2)]
        read.side_effect = lambda conn, start, end: ([DayProgress(start)] if start == end else
                                                   rows if start.year == 2026 else [])
        seen = []
        def consume(*args, **kwargs):
            seen.append((bucket.config.requests_per_second, budget.remaining))
            budget.remaining -= 10
        process.side_effect = consume
        self.assertEqual(cron.tick(None, budget, self.now, emit=lambda _: None), 0)
        self.assertEqual(seen, [(1, 550), (1, 540), (3, 1630), (3, 1620)])
        self.assertEqual(budget.deadline, deadline)
        self.assertEqual(bucket.config.burst, 1)

    def test_history_cannot_restart_or_run_outside_window(self):
        for hour, reason in [(0, None), (6, None), (15, None), (1, "HTTP_429_OBSERVED"),
                             (4, "BUDGET")]:
            bucket = cron.TokenBucket(cron.RateLimitConfig(1, 1))
            budget = cron.CronBudget(object(), bucket)
            budget.stop_reason = reason
            budget.begin_history(self.now.replace(hour=hour))
            self.assertEqual((bucket.config.requests_per_second, budget.remaining), (1, 550))
        budget = cron.CronBudget(object(), bucket)
        budget.begin_history(self.now.replace(hour=5, minute=59))
        self.assertAlmostEqual(budget.deadline-budget.started, 60)
