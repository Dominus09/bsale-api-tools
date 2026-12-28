"""CLI routing only. No Bsale or database connections."""
from datetime import datetime
from unittest.mock import MagicMock

import pytest

from backend.jobs import sync_bsale_sales_cron as cron


@pytest.fixture
def job(monkeypatch):
    mocks = MagicMock()
    for name in ("get_connection", "source_company", "build_company_client", "tick", "supplement"):
        monkeypatch.setattr(cron, name, getattr(mocks, name))
    mocks.now = datetime(2026, 1, 9, 13)
    conn = mocks.get_connection.return_value
    conn.autocommit = conn.closed = False
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.side_effect = [("analytics", mocks.now), (True,)]
    mocks.build_company_client.return_value.session.stats.http_429 = 0
    mocks.tick.return_value = mocks.supplement.return_value = 0
    return mocks


def test_manual_history_requires_explicit_apply(job):
    with pytest.raises(SystemExit) as err:
        cron.main(["--manual-history"])
    assert err.value.code == 2
    job.get_connection.assert_not_called()


def test_manual_history_reuses_lock_and_daytime_limits(job):
    conn = job.get_connection.return_value
    job.supplement.return_value = 1
    assert cron.main(["--apply", "--manual-history"]) == 1
    job.tick.assert_not_called()
    budget = job.supplement.call_args.args[1]
    job.supplement.assert_called_once_with(conn, budget, job.now, manual_history=True)
    budget.begin_history(job.now)
    assert budget.remaining == 550 and budget.deadline - budget.started == 600
    assert budget.bucket.config.requests_per_second == 1
    cur = conn.cursor.return_value.__enter__.return_value
    locks = [call.args for call in cur.execute.call_args_list if "pg_" in call.args[0]]
    assert len(locks) == 2 and locks[0][1] == locks[1][1]
    assert "pg_try_advisory_lock" in locks[0][0] and "pg_advisory_unlock" in locks[1][0]
    job.build_company_client.return_value.session.close.assert_called_once()
    conn.close.assert_called_once()


def test_manual_history_skips_busy_worker_before_api(job):
    cur = job.get_connection.return_value.cursor.return_value.__enter__.return_value
    cur.fetchone.side_effect = [("analytics", job.now), (False,)]
    assert cron.main(["--apply", "--manual-history"]) == 1
    job.source_company.assert_not_called()
    job.build_company_client.assert_not_called()
    job.supplement.assert_not_called()


def test_scheduled_job_still_runs_both_phases(job):
    assert cron.main(["--apply"]) == 0
    budget = job.tick.call_args.args[1]
    args = job.get_connection.return_value, budget, job.now
    job.tick.assert_called_once_with(*args)
    job.supplement.assert_called_once_with(*args)
