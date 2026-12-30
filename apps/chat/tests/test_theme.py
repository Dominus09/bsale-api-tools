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
        chat = Chat(db, Mock(), "", {"56900000001": "Tienda de prueba"})
        with patch.dict(os.environ, ENV):
            app = main.create_app(chat, worker=False)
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
