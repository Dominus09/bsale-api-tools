"""Synthetic invoice history only. Never call the live ERP."""
from contextlib import nullcontext
import json
import unittest
from unittest.mock import patch

import httpx

import catalog
from catalog import Catalog, CatalogError

TOKEN = "history-test-only-" + "x" * 32
RUT, PHONE = "12345678-5", "56900000001"
OTHER = "56900000002"
PILOT = "X-Quillotana-Pilot"
ITEM = {"name": "Agua 500 cc (SEC 12)", "quantity": "48"}


def invoice(day="2026-12-15", items=None):
    return {"date": day, "items": [ITEM] if items is None else items}


def history(*purchases):
    return {"verified": True, "purchases": list(purchases)}


class HistoryCatalogTests(unittest.TestCase):
    def setUp(self):
        self.stream = self.enterContext(patch.object(httpx, "stream"))
        self.erp = Catalog(TOKEN)

    def reply(self, data):
        self.stream.return_value = nullcontext(httpx.Response(200, json=data))

    def test_fixed_private_post_rechecks_access_without_caching(self):
        full = history(invoice(), invoice(), invoice("2026-11-30", [
            {"name": "Producto A", "quantity": "0.000001"},
            {"name": "Producto B", "quantity": "999999999999.123456"},
        ]))
        for body in (full, {"verified": False, "purchases": []}, history()):
            self.reply(body)
            self.assertEqual(self.erp.history(RUT, PHONE), body)
        self.assertIsNone(self.erp._cache)
        self.assertEqual(self.stream.call_count, 3)
        for args, kwargs in self.stream.call_args_list:
            self.assertEqual(args, ("POST", "https://api.quillotana.cl/api/chat/melinka/history"))
            self.assertEqual(kwargs["json"], {"rut": RUT, "phone": PHONE})
            self.assertNotIn("params", kwargs)
            self.assertFalse(kwargs["follow_redirects"])
            self.assertFalse(kwargs["trust_env"])
            self.assertEqual(kwargs["headers"]["X-Quillotana-Chat-Key"], TOKEN)
            self.assertIn("no-store", kwargs["headers"]["Cache-Control"])
            self.assertNotIn(PHONE, str(kwargs["headers"]))
            self.assertNotIn(RUT, str(kwargs["headers"]))

    def test_missing_token_and_noncanonical_identifiers_never_go_on_wire(self):
        with self.assertRaises(CatalogError):
            Catalog("").history(RUT, PHONE)
        for rut, phone in ((RUT, "+56 9 0000 0001"), (RUT, True), (RUT, PHONE + "\n"),
                           (None, PHONE), ("12.345.678-5", PHONE), ("12345678-k", PHONE)):
            with self.assertRaises(CatalogError):
                self.erp.history(rut, phone)
        self.stream.assert_not_called()

    def test_pilot_is_per_lookup_and_never_marks_customer_verified(self):
        erp = Catalog(TOKEN, pilot_phone=PHONE)
        for method, field, rows in ((erp.customer, "variants", [17]),
                                    (erp.history, "purchases", [invoice()])):
            granted = {"verified": False, "pilot": True, field: rows}
            self.reply(granted)
            result = method(RUT, PHONE)
            self.assertEqual(result, granted)
            self.assertIs(result["verified"], False)
            self.assertEqual(self.stream.call_args.kwargs["headers"][PILOT], "rut")
            self.assertEqual(self.stream.call_args.kwargs["json"], {"rut": RUT, "phone": PHONE})
            self.reply(granted)
            with self.assertRaises(CatalogError):
                method(RUT, OTHER)
            self.assertNotIn(PILOT, self.stream.call_args.kwargs["headers"])
            # A later request can be denied or verified normally by the ERP.
            for number in (PHONE, OTHER):
                for verified in (False, True):
                    ordinary = {"verified": verified, field: rows if verified else []}
                    self.reply(ordinary)
                    self.assertEqual(method(RUT, number), ordinary)
                    self.assertEqual(PILOT in self.stream.call_args.kwargs["headers"], number == PHONE)
        self.reply(dict(catalog.SCOPE, checked_at=int(catalog.time()), items=[]))
        erp.load()
        self.assertEqual(self.stream.call_args.args[0], "GET")
        self.assertNotIn(PILOT, self.stream.call_args.kwargs["headers"])

    def test_pilot_default_off_exact_phone_only_and_unsolicited_grants_denied(self):
        for configured in (None, False, int(PHONE), "", PHONE + "\n", " " + PHONE, "+" + PHONE,
                           PHONE[2:], OTHER):
            erp = Catalog(TOKEN, pilot_phone=configured)
            for method, field in ((erp.customer, "variants"), (erp.history, "purchases")):
                self.reply({"verified": False, "pilot": True, field: []})
                with self.subTest(configured=configured, field=field), self.assertRaises(CatalogError):
                    method(RUT, PHONE)
                self.assertNotIn(PILOT, self.stream.call_args.kwargs["headers"])

    def test_pilot_needs_explicit_grant_and_preserves_all_validation(self):
        erp = Catalog(TOKEN, pilot_phone=PHONE)
        for method, field, rows, bad in (
            (erp.customer, "variants", [17], [[1, 1], [True], [-1], [1, 2, 3, 4]]),
            (erp.history, "purchases", [invoice()], [[invoice("bad")], [invoice(items=[])],
             [invoice(items=[dict(ITEM, quantity="-1")])], [invoice()] * 4]),
        ):
            denied = {"verified": False, field: rows}
            granted = {**denied, "pilot": True}
            invalid = [denied, {**granted, "verified": True}, {**granted, "verified": 0},
                       {**granted, "phone": PHONE}, {field: rows, "pilot": True}]
            invalid += [{**granted, "pilot": value} for value in (False, "true", None, 1)]
            invalid += [{**granted, field: values} for values in bad]
            for i, body in enumerate(invalid):
                self.reply(body)
                with self.subTest(field=field, i=i), self.assertRaises(CatalogError):
                    method(RUT, PHONE)

    def test_rejects_unverified_content_wrong_fields_and_bad_dates(self):
        invalid = [
            None, [], {}, {"verified": True}, {"purchases": []},
            {"verified": 1, "purchases": []}, {"verified": True, "purchases": None},
            {"verified": False, "purchases": [invoice()]}, {**history(), "phone": PHONE},
            history(None), history({}), history({**invoice(), "folio": "private"}),
            history(invoice(), invoice("2026-12-16")), history(*[invoice()] * 4),
            history(invoice(items=[])), history(invoice(items=[ITEM] * 501)),
            history(invoice(items=[None])), history(invoice(items=[{**ITEM, "price": "500"}])),
        ]
        invalid += [history(invoice(day)) for day in (
            "2025-02-29", "2026-2-01", "20260411", "2026-W50-1", None, 20261215)]
        for i, data in enumerate(invalid):
            self.reply(data)
            with self.subTest(i=i), self.assertRaises(CatalogError):
                self.erp.history(RUT, PHONE)

    def test_item_names_and_decimal_quantities_have_strict_bounds(self):
        accepted = [{"name": "Ñ" * 256, "quantity": "1.50"}] * 500
        body = history(invoice("2024-02-29", accepted))
        self.reply(body)
        self.assertEqual(self.erp.history(RUT, PHONE), body)
        bad_items = [dict(ITEM, name=name) for name in (
            "", " ", " leading", "trailing ", "A\nB", "A\x00B", "A\u202eB", "x" * 257, False)]
        bad_items += [dict(ITEM, quantity=q) for q in (
            None, True, 4, 1.5, "0", "0.00", "0.0000001", "1000000000000", "01", "00.1",
            "+1", "-1", "1.", ".5", " 2", "1,5", "1e3", "NaN", "Infinity", "١")]
        for i, item in enumerate(bad_items):
            self.reply(history(invoice(items=[ITEM, item])))
            with self.subTest(i=i), self.assertRaises(CatalogError):
                self.erp.history(RUT, PHONE)

    def test_never_replays_or_echoes_on_failure(self):
        sensitive = f"{TOKEN} {PHONE} {RUT} {ITEM['name']}"
        self.reply(history(invoice()))
        self.erp.history(RUT, PHONE)
        headers = {"content-type": "application/json"}
        duplicate = b'{"verified":false,"verified":true,"purchases":[]}'
        too_big = json.dumps(history()).encode() + b" " * (2 * 1024 * 1024)
        replies = [httpx.Response(code, text=sensitive) for code in (200, 302, 403, 404, 500, 503)]
        replies += [httpx.Response(200, headers=headers, content=duplicate),
                    httpx.Response(200, headers=headers, content=too_big),
                    httpx.Response(200, headers=headers, stream=httpx.ByteStream(too_big))]
        self.stream.side_effect = [nullcontext(r) for r in replies] + [httpx.ReadTimeout(sensitive)]
        for i in range(len(replies) + 1):
            with self.subTest(i=i), self.assertRaises(CatalogError) as caught:
                self.erp.history(RUT, PHONE)
            for secret in (TOKEN, PHONE, RUT, ITEM["name"]):
                self.assertNotIn(secret, str(caught.exception))
        self.assertEqual(self.stream.call_count, len(replies) + 2)
