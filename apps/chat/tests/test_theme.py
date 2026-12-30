"""Optional Chromium smoke test for the static export. No network or real accounts."""

import os
import unittest
from unittest.mock import Mock, patch

from fastapi.testclient import TestClient

from db import Database
import main
from service import Chat

try:
    from playwright.sync_api import Error, expect, sync_playwright
except ImportError:
    sync_playwright = None


ORIGIN = "https://chat.example.test"
ENV = dict(CHAT_ORIGIN=ORIGIN, CHAT_USERNAME="equipo", CHAT_PASSWORD="solo-pruebas-locales")


@unittest.skipUnless(sync_playwright, "Requiere Playwright")
@unittest.skipUnless((main.OUT / "index.html").is_file(), "Primero ejecuta npm run build")
class ThemeTests(unittest.TestCase):
    def setUp(self):
        chromium = self.enterContext(sync_playwright()).chromium
        try:
            self.browser = chromium.launch(
                executable_path=os.getenv("CHROMIUM_EXECUTABLE"),
                args=["--no-sandbox", "--single-process", "--no-zygote", "--disable-gpu",
                      "--disable-background-networking", "--host-resolver-rules=MAP * ~NOTFOUND"],
            )
        except Error as exc:
            if "executable doesn't exist" in str(exc).lower():
                self.skipTest("Instala Chromium o define CHROMIUM_EXECUTABLE")
            raise
        self.addCleanup(self.browser.close)
        db = Database(":memory:")
        self.addCleanup(db.close)
        self.chat = Chat(db, Mock(), "", {"56900000001": "Tienda de prueba"})
        with patch.dict(os.environ, ENV):
            app = main.create_app(self.chat, worker=False)
        self.client = self.enterContext(TestClient(app, base_url=ORIGIN, follow_redirects=False))

    def local_only(self, route):
        request = route.request
        if not request.url.startswith(ORIGIN + "/"):
            return route.abort()
        self.client.cookies.clear()  # Let the browser own the session.
        reply = self.client.request(request.method, request.url, headers=request.all_headers(),
                                    content=request.post_data_buffer)
        route.fulfill(status=reply.status_code, headers=dict(reply.headers), body=reply.content)

    def check_theme(self, width, height):
        page = self.browser.new_page(viewport=dict(width=width, height=height), color_scheme="light",
                                     service_workers="block", reduced_motion="reduce")
        page.context.route("**/*", self.local_only)
        page.set_default_timeout(5000)
        page.goto(ORIGIN)
        html = page.locator("html")
        logo = page.locator(".brand img")

        def button(name):
            return page.get_by_role("button", name=name, exact=True)

        def check_logo():
            expect(logo).to_be_visible()
            expect(logo).to_have_attribute("src", "/icon.png")
            logo.evaluate("img => img.decode()")

        def palette(selector):
            return page.locator(selector).evaluate(
                "el => [getComputedStyle(el).backgroundColor, getComputedStyle(el).color]"
            )

        expect(button("Activar modo oscuro")).to_be_visible()
        check_logo()
        light = palette(".signin section")
        button("Activar modo oscuro").click()
        expect(html).to_have_attribute("data-theme", "dark")
        page.reload()
        expect(button("Activar modo claro")).to_be_visible()
        expect(html).to_have_attribute("data-theme", "dark")
        self.assertNotEqual(light, palette(".signin section"))
        page.get_by_label("Usuario", exact=True).fill(ENV["CHAT_USERNAME"])
        page.get_by_label("Contraseña", exact=True).fill(ENV["CHAT_PASSWORD"])
        button("Entrar a la bandeja").click()
        expect(page.locator(".inbox")).to_be_visible()
        check_logo()

        def inbox_and_dialog(theme):
            expect(html).to_have_attribute("data-theme", theme)
            button("Asistente y consumo").click()
            expect(page.get_by_role("dialog")).to_be_visible()
            button("Verificar conexiones").click()
            expect(page.get_by_text("GOWA permite leer este chat.", exact=True)).to_be_visible()
            expect(page.get_by_text("Falta configurar la clave de OpenAI.", exact=True)).to_be_visible()
            colors = palette(".inbox"), palette("dialog")
            button("Cerrar").click()
            return colors

        dark_inbox, dark_dialog = inbox_and_dialog("dark")
        button("Activar modo claro").click()
        light_inbox, light_dialog = inbox_and_dialog("light")
        self.assertNotEqual(dark_inbox, light_inbox)
        self.assertNotEqual(dark_dialog, light_dialog)
        page.reload()
        expect(page.locator(".inbox")).to_be_visible()
        expect(html).to_have_attribute("data-theme", "light")

    def test_desktop(self):
        self.check_theme(1440, 900)

    def test_phone(self):
        self.check_theme(390, 844)

    def check_quote(self, width, height):
        snapshot = self.chat.snapshot
        self.enterContext(patch.object(self.chat, "snapshot", side_effect=lambda: {
            **snapshot(), "erp_configured": True,
        }))
        calls = []
        phone = "56900000001"
        item = dict(id=22, name="Harina sin polvos de hornear", type="1 kg", barcode="0000022",
                    price="1250.00", stock=48, sec=12, step=4)
        other = dict(item, id=11, type="500 g", barcode="0000011", sec=None)
        # The verified price changed after search. Only the ERP response goes into the draft.
        available = dict(available=True, units=24, total=31920, checked_at=1735689660,
                         body="Harina 1 kg · 2 cajas\nTotal actualizado $31.920.")
        unavailable = dict(available=False, units=52, total=None, checked_at=1735689720,
                           body="Para 52 unidades de harina debo confirmar el stock.")

        def intercept(route):
            req = route.request
            if req.url == ORIGIN + "/api/catalog":
                calls.append(("catalog", req.post_data_json))
                items = [item] if req.post_data_json["query"] == item["barcode"] else [other, item]
                return route.fulfill(json={"items": items, "checked_at": 1735689600})
            if req.url == ORIGIN + "/api/quote":
                calls.append(("quote", req.post_data_json))
                return route.fulfill(json=available if req.post_data_json["unit"] == "box" else unavailable)
            if req.url in (ORIGIN + "/api/send", ORIGIN + "/api/suggest"):
                calls.append(("unexpected", req.url))
                return route.abort()
            return self.local_only(route)

        page = self.browser.new_page(viewport=dict(width=width, height=height), color_scheme="light",
                                     service_workers="block", reduced_motion="reduce")
        page.context.route("**/*", intercept)
        page.set_default_timeout(5000)
        page.goto(ORIGIN)

        def button(name):
            return page.get_by_role("button", name=name, exact=True)

        page.get_by_label("Usuario", exact=True).fill(ENV["CHAT_USERNAME"])
        page.get_by_label("Contraseña", exact=True).fill(ENV["CHAT_PASSWORD"])
        button("Entrar a la bandeja").click()
        page.locator(".inbox .contact").click()
        expect(button("Manual")).to_have_attribute("aria-pressed", "true")
        composer = page.get_by_label("Mensaje", exact=True)
        dialog = page.get_by_role("dialog", name="Cotizar para Melinka")
        draft = "¡Hola! Te dejo la información."
        composer.fill(draft)

        def fits():
            self.assertTrue(dialog.evaluate("el => el.scrollWidth <= el.clientWidth"))

        def select(query):
            button("Cotizar").click()
            expect(dialog).to_be_visible()
            dialog.get_by_label("Nombre o código de barras").fill(query)
            button("Buscar").click()
            variant = dialog.get_by_role("button").filter(has_text=item["barcode"])
            expect(variant).to_contain_text("Stock BC 48 un.")
            fits()
            variant.click()
            expect(button("Cajas de 12")).to_have_attribute("aria-pressed", "true")
            fits()

        expect(page.locator("html")).to_have_attribute("data-theme", "light")
        select("Harina")
        dialog.get_by_label("Cantidad de cajas").fill("2")
        button("Verificar precio y stock").click()
        expect(dialog.locator(".quote-total")).to_contain_text("$31.920")
        fits()
        button("Insertar en mensaje").click()
        expect(dialog).to_be_hidden()
        draft += "\n\n" + available["body"]
        expect(composer).to_have_value(draft)
        expect(composer).to_be_editable()

        button("Activar modo oscuro").click()
        if width <= 390:
            page.set_viewport_size({"width": 320, "height": 568})
        expect(page.locator("html")).to_have_attribute("data-theme", "dark")
        select(item["barcode"])
        button("Unidades").click()
        quantity = dialog.get_by_label("Cantidad de unidades")
        quantity.fill("51")
        expect(button("Verificar precio y stock")).to_be_disabled()
        quantity.fill("52")
        button("Verificar precio y stock").click()
        expect(dialog.get_by_text("Por confirmar", exact=True)).to_be_visible()
        expect(dialog.locator(".quote-total")).to_have_count(0)
        fits()
        button("Insertar en mensaje").click()
        expect(composer).to_have_value(draft + "\n\n" + unavailable["body"])
        self.assertEqual(calls, [
            ("catalog", dict(phone=phone, query="Harina")),
            ("quote", dict(phone=phone, variant=22, quantity=2, unit="box")),
            ("catalog", dict(phone=phone, query=item["barcode"])),
            ("quote", dict(phone=phone, variant=22, quantity=52, unit="unit")),
        ])
        self.chat.gowa.send.assert_not_called()

    def test_quote_desktop(self):
        self.check_quote(1440, 900)

    def test_quote_phone(self):
        self.check_quote(390, 844)
