"""In-process contract tests. The ERP connection is always replaced by a fixture."""

from decimal import Decimal
import os
import unittest
from unittest.mock import call, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from psycopg2.errors import InsufficientPrivilege

from backend.routers import chat_melinka as channel


PATH = "/api/chat/melinka/catalog"
CUSTOMER = "/api/chat/melinka/customer"
CONTACT = {"rut": "12345678-5", "phone": "56900000000"}
UNKNOWN = {"verified": False, "variants": []}
KEY = "test-only-not-a-real-credential-" + "x" * 16
HEADER = "X-Quillotana-Chat-Key"
NOW = Decimal("1800000000.50")


def row(**changes):
    # Columns follow the fixed projection in CATALOG_SQL, with synthetic data.
    values = dict(
        checked=NOW, vid=17, product="  Agua  ", description="Pack 6   (SEC 4)",
        category=" Bebidas ", barcode="000001", source_sec=4, master_sec=4,
        sale="PARCIAL", step=2, gross=Decimal("1234.56"), price_at=NOW-60,
        available=Decimal("15.9"), stock_at=NOW-45,
    )
    values.update(changes)
    return tuple(values.values())


class ChatMelinkaTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, CHAT_ERP_TOKEN=KEY))
        self.connect = self.enterContext(patch.object(channel, "get_connection"))
        self.conn = self.connect.return_value
        self.cursor = self.conn.cursor.return_value.__enter__.return_value
        self.cursor.fetchall.return_value = [row()]
        app = FastAPI()
        app.include_router(channel.router, prefix="/api")
        self.http = self.enterContext(TestClient(app))

    def get(self, path=PATH):
        return self.http.get(path, headers={HEADER: KEY})

    def customer(self, **changes):
        return self.http.post(CUSTOMER, json={**CONTACT, **changes}, headers={HEADER: KEY})

    def test_customer_requires_private_post_before_reading_or_accessing_data(self):
        for headers in ({}, {HEADER: "wrong"}, [(HEADER, KEY), (HEADER, KEY)]):
            denied = self.http.post(CUSTOMER, content=b"{", headers=headers)
            self.assertEqual(denied.status_code, 403)
            self.assertIn("no-store", denied.headers["cache-control"])
        self.assertEqual(self.get(CUSTOMER).status_code, 405)
        self.assertEqual(self.http.post(CUSTOMER + "?office_id=2", json=CONTACT,
                                        headers={HEADER: KEY}).status_code, 400)
        self.assertNotIn(CUSTOMER, self.http.get("/openapi.json").json()["paths"])
        self.connect.assert_not_called()

    def test_customer_rejects_invalid_rut_check_digits_phone_and_extra_fields(self):
        for rut in ("12345678-6", "6-k", "123456785", "12.345.678-5", "01-9", "0-0",
                    "123456789-0", "1-9\n", True, None, 123456785, {}):
            self.assertEqual(self.customer(rut=rut).json(), UNKNOWN)
        for phone in ("+56900000000", "900000000", "5690000000", "569000000000",
                      "56200000000", "56900000000\n", None, 56900000000, []):
            self.assertEqual(self.customer(phone=phone).json(), UNKNOWN)
        self.assertEqual(self.customer(office_id=2).json(), UNKNOWN)
        self.connect.assert_not_called()

    def test_customer_malformed_or_duplicate_input_is_never_echoed(self):
        for body in (b"[", b"[]", b"{}", b"\xff", b'{"rut":"12345678-5"}',
                     b'{"rut":"12345678-5","rut":"1-9","phone":"56900000000"}',
                     b'{"rut":"1-9","phone":"56900000000"}' + b" " * 512):
            result = self.http.post(CUSTOMER, content=body,
                                    headers={HEADER: KEY, "content-type": "application/json"})
            self.assertEqual(result.status_code, 200)
            self.assertEqual(result.json(), UNKNOWN)
            self.assertIn("no-store", result.headers["cache-control"])
        self.connect.assert_not_called()

    def test_customer_private_read_returns_only_variant_ids(self):
        self.cursor.fetchall.return_value = [([47, 11, 28],)]
        result = self.customer()
        self.assertEqual(result.status_code, 200)
        self.assertIn("no-store", result.headers["cache-control"])
        self.assertEqual(result.json(), {"verified": True, "variants": [47, 11, 28]})
        self.assertEqual(self.cursor.execute.call_args_list, [
            call("SET TRANSACTION READ ONLY"), call("SET LOCAL statement_timeout = '8s'"),
            call(channel.CUSTOMER_SQL, (CONTACT["rut"], "900000000")),
        ])
        self.conn.commit.assert_not_called()
        self.conn.rollback.assert_called_once()
        self.conn.close.assert_called_once()

    def test_customer_unknown_and_no_history_are_distinct(self):
        self.cursor.fetchall.return_value = []
        self.assertEqual(self.customer().json(), UNKNOWN)
        self.cursor.fetchall.return_value = [([],)]
        for rut in ("1-9", "6-K", "10000013-K"):
            self.assertEqual(self.customer(rut=rut).json(), {"verified": True, "variants": []})

    def test_customer_ambiguous_or_malformed_result_fails_closed(self):
        for rows in ([([45],), ([3],)], [([1, 2, 3, 4],)], [(None,)], [([True],)],
                     [([CONTACT["rut"]],)], [([-1],)], [([0],)]):
            self.cursor.fetchall.return_value = rows
            self.assertEqual(self.customer().json(), UNKNOWN)

    def test_customer_db_failure_or_permission_denial_discloses_nothing(self):
        for error in (InsufficientPrivilege("sales.contact_edits"), RuntimeError(str(CONTACT))):
            self.cursor.fetchall.side_effect = error
            result = self.customer()
            self.assertEqual(result.status_code, 503)
            self.assertEqual(result.json(), UNKNOWN)
            self.assertIn("no-store", result.headers["cache-control"])
        self.assertEqual(self.conn.rollback.call_count, 2)
        self.assertEqual(self.conn.close.call_count, 2)

    def test_denied_before_database_even_if_secret_is_unset_or_invalid(self):
        for headers in ({}, {HEADER: "wrong"}, [(HEADER, KEY), (HEADER, KEY)]):
            denied = self.http.get(PATH, headers=headers)
            self.assertEqual(denied.status_code, 403)
            self.assertNotIn(KEY, denied.text)
            self.assertIn("no-store", denied.headers["cache-control"])
        for bad in ("", "x" * 31, " " * 32, "á" * 32):
            with patch.dict(os.environ, CHAT_ERP_TOKEN=bad):
                self.assertEqual(self.get().status_code, 403)
        del os.environ["CHAT_ERP_TOKEN"]
        self.assertEqual(self.get().status_code, 403)
        self.connect.assert_not_called()

    def test_no_scope_overrides_or_writes(self):
        self.assertEqual(self.get(PATH + "?price_list=13&office_id=2").status_code, 400)
        self.assertEqual(self.http.post(PATH, headers={HEADER: KEY}).status_code, 405)
        self.assertNotIn(PATH, self.http.get("/openapi.json").json()["paths"])
        self.connect.assert_not_called()

    def test_gross_available_units_and_only_the_public_projection(self):
        result = self.get()
        self.assertEqual(result.status_code, 200)
        self.assertIn("no-store", result.headers["cache-control"])
        self.assertEqual(result.json(), {
            "company_id": 3, "price_list_id": 16, "office_id": 1, "checked_at": int(NOW),
            "items": [{"id": 17, "name": "Agua Pack 6 (SEC 4)", "type": "Bebidas",
                       "barcode": "000001", "price": "1234.56", "stock": 15, "sec": 4,
                       "step": 2, "price_at": int(NOW-60), "stock_at": int(NOW-45)}],
        })
        self.assertEqual(self.cursor.execute.call_args_list, [
            call("SET TRANSACTION READ ONLY"), call("SET LOCAL statement_timeout = '8s'"),
            call(channel.CATALOG_SQL),
        ])
        self.conn.commit.assert_not_called()
        self.conn.rollback.assert_called_once()
        self.conn.close.assert_called_once()

    def test_freshness_is_independent_and_preserves_timestamps(self):
        fraction = Decimal("0.1")
        self.cursor.fetchall.return_value = [
            row(price_at=NOW-86400, stock_at=NOW-7200),
            row(price_at=NOW-86400-fraction),
            row(stock_at=NOW-7200-fraction),
            row(price_at=NOW+fraction, stock_at=NOW+fraction),
            row(price_at=None, stock_at=None),
            row(gross=None, available=None),
            row(gross=0, available=0),
            row(gross=Decimal("NaN"), available=Decimal("Infinity")),
        ]
        items = self.get().json()["items"]
        self.assertEqual([(r["price"], r["stock"]) for r in items], [
            ("1234.56", 15), (None, 15), ("1234.56", None), (None, None),
            (None, None), (None, None), (None, 0), (None, None),
        ])
        self.assertEqual(items[1]["price_at"], int(NOW-86400-fraction))
        self.assertEqual(items[2]["stock_at"], int(NOW-7200-fraction))

    def test_pack_is_not_sec_and_conflicts_never_quote_a_case(self):
        self.cursor.fetchall.return_value = [
            row(source_sec=None, master_sec=None, description="Pack 6 x 500 ml"),
            row(source_sec=None, master_sec=None, description="Pack 6 (SEC 8)", step=None),
            row(source_sec=4, master_sec=8),
            row(description="SEC 4 (SEC 6)"),
            row(sale="UNITARIO", step=4),
            row(sale="ENTERA", step=None),
        ]
        items = self.get().json()["items"]
        self.assertEqual([(r["sec"], r["step"]) for r in items],
                         [(None, 1), (8, 8), (None, 1), (None, 1), (4, 1), (4, 4)])

    def test_inactive_scope_fails_closed_but_empty_catalog_is_distinct(self):
        self.cursor.fetchall.return_value = []
        self.assertEqual(self.get().status_code, 503)
        self.cursor.fetchall.return_value = [row(vid=None)]
        self.assertEqual(self.get().json()["items"], [])

    def test_db_failure_never_leaks_or_falls_back(self):
        self.cursor.fetchall.side_effect = RuntimeError("sensitive database detail")
        result = self.get()
        self.assertEqual(result.status_code, 503)
        self.assertNotIn("sensitive", result.text)
        self.assertIn("no-store", result.headers["cache-control"])
        self.connect.assert_called_once()
        self.conn.rollback.assert_called_once()
        self.conn.close.assert_called_once()
