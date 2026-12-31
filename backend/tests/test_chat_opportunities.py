"""Private sales dashboard. Synthetic daily net-quantity fixtures only."""
from datetime import date, timedelta
from decimal import Decimal
import os
import unittest
from unittest.mock import call, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.routers import chat_melinka as channel


PATH = "/api/chat/melinka/opportunities"
KEY = "test-" + "x" * 40
HEADER = "X-Quillotana-Chat-Key"
DAY = date(2026, 11, 5)


def row(age=None, variant=None, units=None, *, shop="Local A", client=1, review=False, ready=True):
    sold = DAY - timedelta(days=age) if age is not None else None
    return DAY, ready, client, shop, review, sold, variant, units


class OpportunityTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, CHAT_ERP_TOKEN=KEY))
        self.connect = self.enterContext(patch.object(channel, "get_connection"))
        self.db = self.connect.return_value
        self.cur = self.db.cursor.return_value.__enter__.return_value
        app = FastAPI()
        app.include_router(channel.router, prefix="/api")
        self.http = self.enterContext(TestClient(app))

    def get(self, rows):
        self.cur.fetchall.return_value = rows
        return self.http.get(PATH, headers={HEADER: KEY})

    def test_server_auth_only_no_scope_override(self):
        for headers in ({}, {HEADER: "invalid"}, [(HEADER, KEY)] * 2):
            response = self.http.get(PATH, headers=headers)
            self.assertEqual(response.status_code, 403)
            self.assertIn("no-store", response.headers["cache-control"])
        self.assertEqual(self.http.get(PATH+"?limit=1", headers={HEADER: KEY}).status_code, 400)
        self.assertEqual(self.http.post(PATH, headers={HEADER: KEY}).status_code, 405)
        self.assertNotIn(PATH, self.http.get("/openapi.json").json()["paths"])
        self.connect.assert_not_called()

    def test_single_read_limited_projection_and_different_buying_days(self):
        response = self.get([row(24, 87, 12), row(17, 87, 24), row(10, 87, 120), row(10, 77, 8)])
        self.assertEqual(response.status_code, 200)
        self.assertIn("no-store", response.headers["cache-control"])
        payload = response.json()
        self.assertEqual(payload.keys(), {"company_id", "office_id", "days", "as_of", "clients"})
        self.assertEqual((payload["company_id"], payload["office_id"], payload["days"]), (3, 1, 180))
        self.assertEqual(payload["as_of"], DAY.isoformat())
        client, = payload["clients"]
        self.assertEqual(client.keys(), {"id", "name", "last_date", "days_since", "purchase_days",
                                         "cadence_days", "priority", "reason", "products"})
        self.assertEqual(client["last_date"], "2026-10-26")
        self.assertEqual((client["priority"], client["purchase_days"], client["cadence_days"]),
                         ("high", 3, 7))
        self.assertEqual(client["products"], [dict(variant_id=87, purchase_days=3, days_since=10,
                                                   cadence_days=7, typical_quantity=24)])
        self.assertEqual(self.cur.execute.call_args_list, [
            call("SET TRANSACTION READ ONLY"), call("SET LOCAL statement_timeout = '8s'"),
            call(channel.OPPORTUNITIES_SQL)])
        self.db.rollback.assert_called_once()
        self.db.commit.assert_not_called()
        self.db.close.assert_called_once()

    def test_due_product_ranks_before_recent_one_with_deterministic_cap(self):
        rows = [row(age, 5, 24) for age in (29, 22, 15, 8, 1)]
        rows += [row(age, 6, 12) for age in (24, 17, 10)]
        rows += [row(age, 7, Decimal("2.5")) for age in (29, 22, 15)]
        rows += [row(age, 8, 12) for age in (155, 90)]
        client = self.get(rows).json()["clients"][0]
        self.assertEqual([p["variant_id"] for p in client["products"]], [6, 7, 5])
        self.assertIsNone(client["products"][1]["typical_quantity"])
        self.assertEqual(client["days_since"], 1)

    def test_no_history_or_uncertain_credits_cannot_suggest(self):
        response = self.get([row(client=4, review=True), row(client=5, shop=""),
                             row(10, 7, 8, client=6, shop="Local 900000000")])
        for entry in response.json()["clients"]:
            self.assertEqual(entry["products"], [])
            self.assertEqual(entry["priority"], "review")
            self.assertIsNone(entry["cadence_days"])
        self.assertNotIn("900000000", response.text)
        self.assertEqual(self.get([row(client=None, shop=None)]).json()["clients"], [])

    def test_priorities_and_no_cadence_after_just_two_dates(self):
        rows = [row(age, 4, 11, client=i) for i, start in enumerate([1, 8, 6], 1)
                for age in (start, start+7, start+14)]
        rows.extend([row(180, 4, 12, client=4), row(13, 4, 10, client=4)])
        clients = self.get(rows).json()["clients"]
        self.assertEqual([c["priority"] for c in clients], ["high", "medium", "low", "review"])
        self.assertEqual([c["id"] for c in clients], [2, 3, 1, 4])
        self.assertIsNone(clients[-1]["products"][0]["cadence_days"])
        self.assertEqual(clients[-1]["products"][0]["typical_quantity"], 10)

    def test_incomplete_windows_invalid_data_or_timeout_cannot_return_partial_results(self):
        for invalid in (row(ready=False), row(0, 1, 12), row(181, 1, 12), row(9, False, 12),
                        row(9, 1, 0), row(9, 1, "NaN"), row(10, 1, 12), row(2, 1, 1, review=True)):
            result = self.get([row(10, 1, 12), invalid])
            self.assertEqual(result.status_code, 503)
            self.assertNotIn("Local A", result.text)
        self.cur.fetchall.side_effect = RuntimeError("sensitive")
        result = self.get([])
        self.assertEqual(result.status_code, 503)
        self.assertIn("no-store", result.headers["cache-control"])
        self.assertNotIn("sensitive", result.text)
