"""HTTPS tests against in-memory SQLite, a stub gateway and a stub model."""

from base64 import b64encode
from hashlib import sha256
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from fastapi.testclient import TestClient

from db import Database
from gowa import Gowa, GowaError
import luna
import main
import service


ORIGIN = "https://chat.example.test"
PHONE = "56900000001"
ENV = {
    "CHAT_USERNAME": "equipo",
    "CHAT_PASSWORD": "contraseña-ficticia-piloto",
    "CHAT_ORIGIN": ORIGIN,
}


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, ENV))
        self.now = self.enterContext(patch.object(service, "now", return_value=1800000000))
        self.model = self.enterContext(patch.object(luna, "generate", return_value={
            "body": "La fecha está por confirmar.", "model": luna.MODEL,
            "cost_usd_micro": 25, "input_tokens": 150, "output_tokens": 20,
        }))
        self.gateway = Mock(spec=Gowa)
        self.gateway.send.return_value = "id-saliente"
        db = Database(":memory:")
        self.addCleanup(db.close)
        chat = service.Chat(db, self.gateway, "fake-key", {PHONE: "Prueba"})
        self.chat = chat
        out = Path(self.enterContext(TemporaryDirectory()))
        self.script = "self.test = 'Melinka & Quillotana';"
        (out / "index.html").write_text(
            f'<script src="/app.js"></script><script>{self.script}</script>', encoding="utf-8"
        )
        self.enterContext(patch.object(main, "OUT", out))
        app = main.create_app(chat, worker=False)
        self.client = self.enterContext(TestClient(app, base_url=ORIGIN, headers={"Origin": ORIGIN}))

    def login(self):
        result = self.client.post("/api/login", json={
            "username": ENV["CHAT_USERNAME"], "password": ENV["CHAT_PASSWORD"],
        })
        self.assertEqual(result.json(), {"ok": True})

    def post(self, route, **data):
        result = self.client.post(f"/api/{route}", json=data)
        self.assertEqual(result.status_code, 200, result.text)
        return result.json()

    def state(self):
        return self.client.get("/api/state").json()

    def test_public_static_and_security_headers(self):
        self.assertEqual(self.client.get("/health").json(), {"ok": True, "release": luna.RELEASE})
        html = self.client.get("/")
        self.assertIn(self.script, html.text)
        digest = b64encode(sha256(self.script.encode()).digest()).decode()
        policy = html.headers["content-security-policy"]
        self.assertIn(f"script-src 'self' 'sha256-{digest}'", policy)
        self.assertNotIn("'unsafe-inline'", policy.split("script-src ")[1].split(";")[0])
        self.assertIn("frame-ancestors 'none'", policy)
        for path in ("/docs", "/redoc", "/openapi.json"):
            self.assertEqual(self.client.get(path).status_code, 404)
        for result in (html, self.client.get("/health"), self.client.get("/api/state")):
            self.assertEqual(result.headers["cache-control"], "no-store")
            self.assertEqual(result.headers["x-content-type-options"], "nosniff")
            self.assertEqual(result.headers["x-frame-options"], "DENY")

    def test_api_private_even_before_validation(self):
        self.assertEqual(self.client.get("/api/state").status_code, 401)
        for route in ("settings", "send", "suggest", "contact", "connections", "catalog", "quote", "basket"):
            self.assertEqual(self.client.post("/api/" + route, json={}).status_code, 401)
        self.login()
        result = self.client.post("/api/contact", json={"phone": PHONE, "mode": "auto"},
                                  headers={"Origin": "https://other.example.test"})
        self.assertEqual(result.status_code, 403)
        self.assertEqual(self.state()["contacts"][0]["mode"], "manual")
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()

    def test_connections_read_only_for_allowed_contact(self):
        self.login()
        before = self.state()
        self.gateway.messages.return_value = [{"body": "texto reservado"}]
        with patch.object(luna, "check_model") as catalog:
            denied = self.client.post("/api/connections", json={"phone": "56900000002"})
            self.assertEqual(denied.status_code, 409)
            self.gateway.check_device.assert_not_called()
            self.gateway.messages.assert_not_called()
            catalog.assert_not_called()
            report = self.post("connections", phone=PHONE)
            catalog.assert_called_once_with("fake-key")
        self.gateway.check_device.assert_called_once_with()
        self.gateway.messages.assert_called_once_with(PHONE, self.now.return_value)
        for key in ("device", "chat", "openai"):
            self.assertTrue(report[key]["ok"])
        self.assertNotIn("fake-key", str(report))
        self.assertNotIn("texto reservado", str(report))
        self.assertEqual(self.state(), before)
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()

    def test_connections_isolate_errors(self):
        self.login()
        self.gateway.check_device.side_effect = GowaError("GOWA HTTP 404. Dispositivo no encontrado.")
        self.gateway.messages.side_effect = RuntimeError("secreto interno")
        with patch.object(luna, "check_model"):
            report = self.post("connections", phone=PHONE)
        self.assertFalse(report["device"]["ok"])
        self.assertIn("404", report["device"]["detail"])
        self.assertFalse(report["chat"]["ok"])
        self.assertNotIn("secreto interno", str(report))
        self.assertTrue(report["openai"]["ok"])
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()

    def test_catalog_and_quote_have_fixed_scope_and_recheck(self):
        self.login()
        self.chat.catalog = Mock(configured=True)
        stamp = self.now.return_value
        row = dict(id=20, name="Cristal Lager lata 470 cc", type="Cerveza", barcode="00112233",
                   price="1000", stock=480, price_at=stamp, stock_at=stamp, sec=24, step=24)
        self.chat.catalog.load.return_value = dict(items=[row], checked_at=stamp)
        before = self.state()
        quote = dict(phone=PHONE, variant=20, unit="box", quantity=20)
        for changes in ({"quantity":0},{"quantity":True},{"quantity":"1"},{"quantity":10000},
                        {"unit":"pack"},{"variant":False},{"price":1},{"office_id":2},{"discount":10}):
            self.assertEqual(self.client.post("/api/quote",json={**quote,**changes}).status_code,422)
        for route, payload in (("catalog",dict(query="Cristal")),("quote",quote)):
            response = self.client.post("/api/"+route,json={**payload,"phone":"56900000002"})
            self.assertEqual(response.status_code,409)
            response = self.client.post("/api/"+route,json={**payload,"phone":PHONE,"price_list_id":13})
            self.assertEqual(response.status_code,422)
        self.chat.catalog.load.assert_not_called()
        with patch.object(luna,"check_model"):
            self.assertTrue(self.post("connections",phone=PHONE)["erp"]["ok"])
        self.assertEqual(self.post("catalog",phone=PHONE,query="Cristal 470")["items"],[row])
        row.update(price="1100")
        result = self.post("quote",**quote)
        self.assertEqual((result["available"],result["units"],result["total"]), (True,480,528000))
        self.assertIn("$1.100 por unidad",result["preview_body"])
        self.assertNotIn("528.000",result["preview_body"])
        self.chat.catalog.load.assert_called_with(fresh=True)
        row.update(stock=479)
        self.assertIsNone(self.post("quote",**quote)["total"])
        self.assertEqual(self.state(),before)
        self.model.assert_not_called()
        self.gateway.send.assert_not_called()

    def test_basket_validates_before_fetch_and_prices_in_one_snapshot(self):
        self.login()
        self.chat.catalog = Mock(configured=True)
        stamp = self.now.return_value
        row = dict(id=7, name="Producto A", type="Bebidas", barcode="0007", price="750.50",
                   stock=24, price_at=stamp, stock_at=stamp, sec=12, step=12)
        self.chat.catalog.load.return_value = dict(items=[row,dict(row,id=8,name="Producto B",price="1000")],
                                                   checked_at=stamp)
        a = dict(variant=7,quantity=2,unit="box")
        b = dict(variant=8,quantity=12,unit="unit")
        for items in ([], [a,a], [a,dict(b, price=1)], [dict(a,quantity=True)],
                      [dict(a,variant=idx) for idx in range(1,10)], [a,dict(b,unit='pack')]):
            self.assertEqual(self.client.post('/api/basket',json=dict(phone=PHONE,items=items)).status_code,422)
        self.assertEqual(self.client.post('/api/basket',json=dict(phone="56900000002",items=[a,b])).status_code,409)
        self.chat.catalog.load.assert_not_called()
        result = self.post("basket",phone=PHONE,items=[a,b])
        self.chat.catalog.load.assert_called_once_with(fresh=True)
        self.assertEqual([r['total'] for r in result['lines']], [18012,12000])
        self.assertEqual(result["total"],30012)
        self.assertIn("por unidad",result["preview_body"])
        self.assertNotIn("Subtotal",result["preview_body"])
        self.assertNotIn("30.012",result["preview_body"])
        self.assertEqual(self.post("basket",phone=PHONE,items=[a])["total"],18012)
        self.assertEqual(self.state()['usage']['calls'],0)
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()

    def test_manual_contact_settings_and_idempotent_send(self):
        self.login()
        initial = self.state()
        self.assertEqual(initial["username"], ENV["CHAT_USERNAME"])
        self.assertNotIn("fake-key", str(initial))
        self.assertEqual(self.post("settings", cents=100, prompt="  Mensajes breves. "), {"ok": True})
        self.assertEqual(self.post("contact", phone=PHONE, note="  nota  ", status="resolved",
                                   mode="copilot", read=True), {"ok": True})
        contact = self.state()["contacts"][0]
        self.assertEqual((contact["note"], contact["mode"], contact["status"]), ("nota", "copilot", "resolved"))
        self.post("settings", cents=0, prompt="Mensajes breves.")
        self.assertEqual(self.state()["contacts"][0]["mode"], "manual")
        request_id = str(uuid4())
        for _ in range(2):
            self.assertEqual(self.post("send", phone=PHONE, body=" ¡Hola! ", request_id=request_id), {"ok": True})
        self.gateway.send.assert_called_once_with(PHONE, "¡Hola!", idempotency_key=request_id)
        self.assertEqual(self.state()["usage"]["calls"], 0)
        self.model.assert_not_called()

    def test_draft_and_conflict(self):
        self.login()
        self.now.return_value += 2
        self.gateway.messages.return_value = [{
            "id": "in-1", "ts": self.now.return_value, "body": "!prueba ¿Cuándo despachan?", "outgoing": False,
        }]
        self.chat.ingest(PHONE)
        self.post("contact", phone=PHONE, mode="copilot")
        source = self.state()["contacts"][0]["messages"][0]["seq"]
        for _ in range(2):
            self.assertEqual(self.post("suggest", phone=PHONE, source=source),
                             {"draft": "La fecha está por confirmar."})
        self.model.assert_called_once()
        self.gateway.send.assert_not_called()
        bad = self.client.post("/api/contact", json={"phone": "56900000002", "read": True})
        self.assertEqual(bad.status_code, 409)
        self.assertEqual(set(bad.json()), {"detail"})
        self.assertNotIn("56900000002", bad.text)

    def test_strict_validation_and_no_reflection(self):
        self.login()
        send = {"phone": PHONE, "body": "texto privado", "request_id": str(uuid4())}
        cases = {
            "contact": [
                {"read": 1}, {"mode": "bot"}, {"note": "x" * 1001}, {"status": "closed"},
                {"note": "datos\0privados"}, {"phone": "+56 9 0000 0001"}, {"unknown": False},
            ],
            "send": [
                {"body": " "}, {"body": "x" * 2001}, {"request_id": "invalido"},
                {"request_id": "2124ed16-2278-11ef-9d7c-0242ac120002"}, {"auto_source": 3},
            ],
            "suggest": [{"source": x} for x in (False, 0, "3", 1.1)] + [{"source": 1, "auto": True}],
            "settings": [
                {"cents": -1}, {"cents": 101}, {"cents": "5"}, {"cents": True}, {"prompt": "   "},
                {"prompt": "x" * 1501}, {"key": "fake-key"},
            ],
        }
        defaults = {"send": send, "settings": {"prompt": "texto privado", "cents": 10}}
        for route, invalid in cases.items():
            for change in invalid:
                with self.subTest(route=route, field=next(iter(change))):
                    data = {**defaults.get(route, {"phone": PHONE}), **change}
                    result = self.client.post("/api/" + route, json=data)
                    self.assertEqual(result.status_code, 422)
                    self.assertEqual(result.json(), {"detail": "Revisa los datos enviados."})
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()

    def test_unexpected_exception_is_sanitized(self):
        self.login()
        with patch.object(self.chat, "snapshot", side_effect=ValueError("dato privado")):
            with self.assertLogs(main.LOG, level="ERROR") as logs:
                result = self.client.get("/api/state")
        self.assertEqual(result.status_code, 500)
        self.assertNotIn("dato privado", result.text + str(logs.output))
        self.assertEqual(result.headers["cache-control"], "no-store")

    def test_worker_lifecycle_and_owned_resources(self):
        owned = Mock()
        owned.stop = Event()
        started, stopped = Event(), Event()

        def run():
            started.set()
            if owned.stop.wait(5):
                stopped.set()

        owned.loop.side_effect = run
        with patch.object(service, "configured", return_value=owned):
            with TestClient(main.create_app(), base_url=ORIGIN):
                self.assertTrue(started.wait(2))
                self.assertFalse(stopped.is_set())
        self.assertTrue(stopped.is_set())
        owned.gowa.close.assert_called_once()
        owned.db.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
