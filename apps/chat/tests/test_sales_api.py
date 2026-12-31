"""Sales HTTP routes with real auth, an in-memory store and a synthetic ERP."""
import unittest
from unittest.mock import Mock

import erp
import sales

if __package__:
    from . import test_api as api
else:
    import test_api as api


class SalesApiTests(unittest.TestCase):
    login = api.ApiTests.login
    post = api.ApiTests.post

    def setUp(self):
        api.ApiTests.setUp(self)
        self.catalog = self.chat.catalog = Mock(configured=True)
        stamp = self.now.return_value
        self.product = dict(id=51, name="Bebida de prueba 900 cc", type="Bebida", barcode="000051",
                            price="1500", stock=24, price_at=stamp, stock_at=stamp, sec=12, step=12)
        self.catalog.load.return_value = dict(items=[self.product], checked_at=stamp)

    def tearDown(self):
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()
        self.catalog.history.assert_not_called()
        self.catalog.customer.assert_not_called()

    def test_all_routes_require_login_and_origin_before_validation(self):
        routes = [("GET", path) for path in ("opportunities", "orders", "aliases")]
        routes += [("POST", path) for path in ("orders", "aliases", "aliases/remove")]
        for method, path in routes:
            response = self.client.request(method, "/api/" + path)
            self.assertEqual(response.status_code, 401)
            self.assertEqual(response.headers["cache-control"], "no-store")
        self.login()
        for method, path in routes:
            response = self.client.request(method, "/api/" + path,
                                           headers={"Origin": "https://otro.example.test"})
            self.assertEqual(response.status_code, 403)
        self.client.post("/api/logout")
        self.assertEqual(self.client.get("/api/opportunities").status_code, 401)
        self.catalog.opportunities.assert_not_called()
        self.catalog.load.assert_not_called()

    def test_rejects_scope_override_and_untrusted_inputs(self):
        self.login()
        for path, body in [
            ("orders", dict(id=2, action="approve", total=1)),
            ("orders", dict(id=2, action="approve", phone=api.PHONE)),
            ("orders", dict(id=2, action="send")),
            ("orders", dict(id=True, action="reject")),
            ("aliases", dict(phrase="bebida familiar", variant="51")),
            ("aliases", dict(phrase="bebida familiar", variant=51, demo=True)),
            ("aliases", dict(phrase="x" * 56, variant=51)),
            ("aliases/remove", dict(id=False)),
            ("aliases/remove", dict(id=0)),
            ("aliases/remove", dict(id=5, phrase="bebida familiar")),
        ]:
            with self.subTest(path=path, body=body):
                response = self.client.post("/api/" + path, json=body)
                self.assertEqual(response.status_code, 422)
                self.assertEqual(response.json(), {"detail": "Revisa los datos enviados."})
        self.catalog.load.assert_not_called()

    def test_opportunities_filter_out_unavailable_skus_and_private_fields(self):
        self.login()
        product = dict(variant_id=51, purchase_days=6, cadence_days=10, days_since=13, typical_quantity=12)
        self.catalog.load.return_value["items"].append(dict(self.product, id=52, stock=0))
        store = dict(id=4, name="Almacén de prueba", last_date="2026-12-01", days_since=13,
                     purchase_days=8, cadence_days=10, priority="high", reason="Revisar reposición.",
                     products=[product, dict(product, variant_id=52), dict(product, variant_id=53)],
                     phone=api.PHONE, rut="dato-reservado")
        self.catalog.opportunities.return_value = dict(company_id=3, office_id=1, days=180,
                                                       as_of="2026-12-14", clients=[store])
        response = self.client.get("/api/opportunities")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.catalog.opportunities.assert_called_once_with()
        self.catalog.load.assert_called_once_with(fresh=True)
        self.assertNotIn(api.PHONE, response.text)
        self.assertNotIn("dato-reservado", response.text)
        client, = response.json()["clients"]
        self.assertEqual(client["priority"], "high")
        item, = client["products"]
        self.assertEqual(item["variant_id"], 51)
        self.assertIn("$1.500 por unidad", item["price_label"])
        self.assertNotIn(client["name"], client["draft"])
        self.assertNotIn(item["name"], client["draft"])
        self.catalog.opportunities.return_value["office_id"] = 2
        error = self.client.get("/api/opportunities")
        self.assertEqual(error.status_code, 503)
        self.assertNotIn("dato-reservado", error.text)

    def test_review_only_visible_contacts_rechecks_price_and_stock(self):
        self.login()
        line = dict(refs=[erp._ref(self.product)], quantity=1, unit="box")
        state = dict(stage="total", cart=[line], prices=["1500"])
        self.assertIsNone(sales.prepare(self.catalog, dict(state, demo=True)))
        prepared = sales.prepare(self.catalog, state)
        with self.chat.db.tx():
            for source, phone in [(10, api.PHONE), (11, api.PHONE), (12, "56900000002")]:
                sales.record(self.chat.db, source, phone, self.now.return_value, prepared)
        response = self.client.get("/api/orders")
        self.assertEqual({o["id"] for o in response.json()["orders"]}, {10, 11})
        for private in (api.PHONE, "56900000002", "000051"):
            self.assertNotIn(private, response.text)
        self.catalog.load.reset_mock()
        self.assertEqual(self.client.post("/api/orders", json=dict(id=12, action="approve")).status_code, 409)
        self.assertEqual(self.post("orders", id=11, action="reject"), {"ok": True})
        self.catalog.load.assert_not_called()
        approve = dict(id=10, action="approve")
        for stock, price in [(11, "1500"), (24, "1700")]:
            self.product.update(stock=stock, price=price)
            self.assertEqual(self.client.post("/api/orders", json=approve).status_code, 409)
        self.product.update(price="1500")
        self.assertEqual(self.post("orders", **approve), {"ok": True})
        self.catalog.load.assert_called_with(fresh=True)
        self.assertEqual(self.client.post("/api/orders", json=approve).status_code, 409)
        orders = {o["id"]: o for o in self.client.get("/api/orders").json()["orders"]}
        self.assertEqual((orders[10]["status"], orders[11]["status"]), ("approved", "rejected"))
        self.assertEqual(orders[10]["total"], 18000)
        self.assertIn("$18.000", orders[10]["summary"])

    def test_aliases_verified_against_catalog_and_removable_without_leaks(self):
        self.login()
        self.assertEqual(self.client.get("/api/aliases").json(), {"aliases": []})
        for phrase in ("tel " + api.PHONE, "dame dos cajas"):
            error = self.client.post("/api/aliases", json=dict(phrase=phrase, variant=51))
            self.assertEqual(error.status_code, 409)
            self.assertNotIn(phrase, error.text)
        self.catalog.load.assert_not_called()
        self.assertEqual(self.post("aliases", phrase="  Bebida familiar  ", variant=51), {"ok": True})
        self.catalog.load.assert_called_once_with(fresh=True)
        for variant in [51, 999]:
            error = self.client.post("/api/aliases", json=dict(phrase="bebida familiar", variant=variant))
            self.assertEqual(error.status_code, 409)
        item, = self.client.get("/api/aliases").json()["aliases"]
        self.assertEqual(item, dict(id=item["id"], phrase="Bebida familiar", variant=51, name=self.product["name"]))
        self.assertEqual(self.post("aliases/remove", id=item["id"]), {"ok": True})
        self.assertEqual(self.client.get("/api/aliases").json(), {"aliases": []})
        again = self.client.post("/api/aliases/remove", json={"id": item["id"]})
        self.assertEqual(again.status_code, 409)
