"""Synthetic ERP responses only. No live credentials or HTTP connections."""

from contextlib import nullcontext
import json
import unittest
from unittest.mock import patch

import httpx

import catalog
from catalog import Catalog, CatalogError


TOKEN = "fixture-only-" + "x" * 32
RUT = "12345678-5"
PHONE = "56900000001"
NOW = 1800000000


def item(**changes):
    return {
        "id": 17, "name": "Producto de prueba", "type": "Ejemplo", "barcode": "00001",
        "price": "1234.5600", "stock": 0, "sec": 24, "step": 6,
        "price_at": NOW-3600, "stock_at": NOW-600, **changes,
    }


def snapshot(**changes):
    return {"company_id": 3, "price_list_id": 16, "office_id": 1,
            "checked_at": NOW, "items": [item()], **changes}


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.wall = self.enterContext(patch.object(catalog, "time", return_value=NOW))
        self.clock = self.enterContext(patch.object(catalog, "monotonic", return_value=0))
        self.stream = self.enterContext(patch.object(httpx, "stream"))
        self.erp = Catalog(TOKEN)

    def reply(self, data):
        self.stream.return_value = nullcontext(httpx.Response(200, json=data))

    def test_disabled_before_network(self):
        for key in ("", "x" * 31, "á" * 32, " " * 32, TOKEN + "\n"):
            self.assertFalse(Catalog(key).configured)
            with self.assertRaises(CatalogError):
                Catalog(key).load()
        self.stream.assert_not_called()

    def test_customer_checks_use_post_body_and_no_cache(self):
        self.reply(snapshot())
        before = self.erp.load()
        self.stream.reset_mock()
        for verified, ids in ((True, [11, 2, 3]), (True, []), (False, [])):
            body = {"verified": verified, "variants": ids}
            self.reply(body)
            self.assertEqual(self.erp.customer(RUT, PHONE), body)
        self.assertEqual(self.erp.load(), before)
        self.assertEqual(self.stream.call_count, 3)
        for args, kwargs in self.stream.call_args_list:
            self.assertEqual(args, ("POST", "https://api.quillotana.cl/api/chat/melinka/customer"))
            self.assertEqual(kwargs["json"], {"rut": RUT, "phone": PHONE})
            self.assertFalse(kwargs["trust_env"])
            self.assertFalse(kwargs["follow_redirects"])
            self.assertEqual(kwargs["headers"]["X-Quillotana-Chat-Key"], TOKEN)
            self.assertIn("no-store", kwargs["headers"]["Cache-Control"])
            self.assertNotIn(RUT, repr(kwargs["headers"]))
            self.assertNotIn(PHONE, repr(kwargs["headers"]))
            self.assertNotIn("params", kwargs)

    def test_customer_requires_token_and_canonical_input_before_lookup(self):
        with self.assertRaises(CatalogError):
            Catalog("").customer(RUT, PHONE)
        for rut, phone in ((None, PHONE), ("01234567-8", PHONE), ("123456789-1", PHONE),
                           ("12.345.678-5", PHONE), ("12345678-k", PHONE), (RUT, 1),
                           (RUT, "+56 9 0000 0001"), (RUT, PHONE + "\n"), (RUT, "")):
            with self.assertRaises(CatalogError):
                self.erp.customer(rut, phone)
        self.stream.assert_not_called()

    def test_customer_rejects_extra_fields_and_malformed_variant_ids(self):
        invalid = [None, [], {}, {"verified": True}, {"variants": []},
                   {"verified": True, "variants": [], "rut": RUT},
                   {"verified": False, "variants": [1]},
                   {"verified": 1, "variants": []}, {"verified": "false", "variants": []}]
        invalid += [{"verified": True, "variants": ids}
                    for ids in (None, {}, 1, [1, 2, 3, 4], [3, 3], [-1], [0], [True],
                                [None], [{}], ["2"], [2.5], [2**63])]
        for index, document in enumerate(invalid):
            self.reply(document)
            with self.subTest(index=index), self.assertRaises(CatalogError) as failure:
                self.erp.customer(RUT, PHONE)
            self.assertNotIn(RUT, str(failure.exception))

    def test_customer_limits_responses_and_never_echoes_private_values(self):
        self.reply({"verified": True, "variants": [123]})
        self.erp.customer(RUT, PHONE)
        sensitive = f"{RUT} {PHONE} {TOKEN}"
        headers = {"Content-Type": "application/json"}
        oversized = b'{"verified":true,"variants":[]}' + b" " * 1024
        duplicate = '{"verified":false,"verified":true,"variants":[]}'
        responses = [httpx.Response(code, text=sensitive) for code in (200, 301, 403, 404, 500, 503)]
        responses += [httpx.Response(200, headers=headers, content=oversized),
                      httpx.Response(200, headers=headers, stream=httpx.ByteStream(oversized)),
                      httpx.Response(200, headers=headers, content=duplicate)]
        self.stream.side_effect = [nullcontext(r) for r in responses] + [httpx.ReadTimeout(sensitive)]
        for index in range(len(responses)+1):
            with self.subTest(index=index), self.assertRaises(CatalogError) as failure:
                self.erp.customer(RUT, PHONE)
            for secret in (TOKEN, PHONE, RUT):
                self.assertNotIn(secret, str(failure.exception))
        self.assertEqual(self.stream.call_count, len(responses)+2)

    def test_fixed_destination_exact_contract_and_no_mutable_cache_alias(self):
        data = snapshot(items=[item(), item(id=18, sec=50000, step=50000),
                               item(id=19, price=None, stock=None, sec=None, step=1)])
        self.reply(data)
        self.assertTrue(self.erp.configured)
        result = self.erp.load()
        self.assertEqual(result, data)
        result["items"][0]["price"] = "1"
        result["items"].pop()
        self.assertEqual(self.erp.load(), data)
        self.stream.assert_called_once()
        args, kwargs = self.stream.call_args
        self.assertEqual(args, ("GET", "https://api.quillotana.cl/api/chat/melinka/catalog"))
        self.assertFalse(kwargs["follow_redirects"])
        self.assertFalse(kwargs["trust_env"])
        self.assertEqual(kwargs["headers"]["X-Quillotana-Chat-Key"], TOKEN)
        self.assertNotIn(TOKEN, repr(self.erp))

    def test_cache_expiry_and_final_recheck(self):
        self.reply(snapshot())
        self.erp.load()
        self.reply(snapshot(items=[item(price="987.34")]))
        self.clock.return_value = 29
        self.assertEqual(self.erp.load()["items"][0]["price"], "1234.5600")
        self.clock.return_value = 30
        self.assertEqual(self.erp.load()["items"][0]["price"], "987.34")
        self.reply(snapshot(items=[item(stock=12)]))
        self.assertEqual(self.erp.load(fresh=True)["items"][0]["stock"], 12)
        self.assertEqual(self.stream.call_count, 3)

    def test_snapshot_age_checked_again_after_network_and_during_cache(self):
        self.reply(snapshot(checked_at=NOW-60))
        self.erp.load()
        self.wall.return_value = NOW+1
        with self.assertRaises(CatalogError):
            self.erp.load()
        self.assertEqual(self.stream.call_count, 2)
        self.reply(snapshot())
        self.wall.side_effect = [NOW, NOW+61]
        with self.assertRaises(CatalogError):
            self.erp.load(fresh=True)

    def test_age_masks_only_the_field_in_question_and_never_revives_future_data(self):
        self.reply(snapshot(items=[
            item(price_at=NOW-86400, stock_at=NOW-7200),
            item(id=18, stock_at=NOW+1), item(id=19, price_at=NOW+1),
            item(id=20, price_at=None), item(id=21, stock_at=None),
            item(id=22, price_at=NOW-86401), item(id=23, stock_at=NOW-7201), item(id=24, stock_at=0),
        ]))
        rows = self.erp.load()["items"]
        self.assertEqual([(r["price"], r["stock"]) for r in rows], [
            ("1234.5600", 0), ("1234.5600", None), (None, 0), (None, 0),
            ("1234.5600", None), (None, 0), ("1234.5600", None), ("1234.5600", None),
        ])
        self.wall.return_value = NOW+1
        cached = self.erp.load()["items"]
        self.assertIsNone(cached[0]["price"])
        self.assertIsNone(cached[0]["stock"])
        self.assertIsNone(cached[1]["stock"])
        self.assertIsNone(cached[2]["price"])
        self.stream.assert_called_once()

    def test_invalid_documents_fail_closed(self):
        invalid = [None, [], {}, snapshot(company_id=1), snapshot(price_list_id=13),
                   snapshot(office_id=True), snapshot(office_id=2), snapshot(checked_at=NOW+1),
                   snapshot(checked_at=NOW-61), snapshot(checked_at=str(NOW)), snapshot(items={}),
                   snapshot(items=[item(), item()]), snapshot(extra="unexpected")]
        bad_rows = [None, {}, item(cost="1"), item(name=" "), item(name="bad\nname"),
                    item(id=True), item(barcode=1), item(sec=0), item(step=False),
                    item(stock=-1), item(stock=1.5), item(stock_at=True)]
        bad_rows += [item(price=p) for p in (1.1, "NaN", "0", "-1", "1e3", "1.2.3")]
        invalid += [snapshot(items=[bad]) for bad in bad_rows]
        for index, data in enumerate(invalid):
            with self.subTest(index=index), self.assertRaises(CatalogError):
                self.reply(data)
                self.erp.load(fresh=True)

    def test_bad_wire_data_and_oversize_stream(self):
        duplicate = '{"company_id":3,' + json.dumps(snapshot())[1:]
        oversized = json.dumps(snapshot()).encode() + b" " * 1025
        headers = {"Content-Type": "application/json"}
        for reply in (httpx.Response(200, text="wrong type"),
                      httpx.Response(200, headers=headers, content=duplicate),
                      httpx.Response(200, headers=headers, content="not json"),
                      httpx.Response(200, headers=headers, content=oversized),
                      httpx.Response(200, headers=headers, stream=httpx.ByteStream(oversized))):
            self.stream.return_value = nullcontext(reply)
            with patch.object(catalog, "MAX_BYTES", 1024), self.assertRaises(CatalogError):
                self.erp.load(fresh=True)

    def test_no_fallback_after_failed_refresh_and_no_sensitive_errors(self):
        self.reply(snapshot())
        self.erp.load()
        for status in (301, 403, 500, 503):
            self.stream.return_value = nullcontext(httpx.Response(status, text=TOKEN))
            with self.assertRaises(CatalogError) as failure:
                self.erp.load(fresh=True)
            self.assertNotIn(TOKEN, str(failure.exception))
        self.stream.side_effect = httpx.ReadTimeout(TOKEN)
        with self.assertRaises(CatalogError) as failure:
            self.erp.load()
        self.assertNotIn(TOKEN, str(failure.exception))
        self.assertEqual(self.stream.call_count, 6)
