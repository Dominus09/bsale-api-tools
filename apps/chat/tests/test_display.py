"""Check operator takeover and WhatsApp formatting with only the local inbox."""
import re
import unittest
from unittest.mock import Mock, patch

if __package__:
    from . import test_theme as ui
else:
    import test_theme as ui


@unittest.skipUnless(ui.sync_playwright, "Requiere Playwright")
@unittest.skipUnless((ui.main.OUT / "index.html").is_file(), "Primero ejecuta npm run build")
class DisplayTests(unittest.TestCase):
    # Share the offline Chromium and TestClient fixtures without rerunning other UI tests.
    setUp = ui.ThemeTests.setUp
    local_only = ui.ThemeTests.local_only

    def test_checkout_summary_and_quick_replies(self):
        expect = ui.expect
        snapshot = self.chat.snapshot
        checkout = {}

        def state():
            data = snapshot()
            data["contacts"][0]["checkout"] = checkout.copy() or None
            return data

        self.enterContext(patch.object(self.chat, "snapshot", side_effect=state))
        page = self.browser.new_page(viewport=dict(width=1366, height=768), color_scheme="light",
                                     service_workers="block", reduced_motion="reduce")
        page.context.route("**/*", self.local_only)
        page.set_default_timeout(5000)
        page.goto(ui.ORIGIN)
        page.get_by_label("Usuario", exact=True).fill(ui.ENV["CHAT_USERNAME"])
        page.get_by_label("Contraseña", exact=True).fill(ui.ENV["CHAT_PASSWORD"])
        page.get_by_role("button", name="Entrar a la bandeja", exact=True).click()
        details = page.locator(".details")
        summary = details.get_by_role("region", name="Cotización")
        expect(details).to_be_visible()
        expect(summary).to_have_count(0)
        for stage, verified, count, title, status in [
            ("rut", None, 0, "Esperando RUT", "Verificación pendiente"),
            ("select", True, 0, "Eligiendo presentación", "Cliente verificado"),
            ("add", True, 1, "Agregando productos", "Cliente verificado"),
            ("confirm", False, 2, "Esperando confirmación", "Sin personalización"),
            ("total", False, 8, "Total calculado", "Sin personalización"),
            ("review", True, 1, "Producto por revisar", "Cliente verificado"),
        ]:
            checkout.update(stage=stage, verified=verified, count=count)
            page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
            expect(summary.locator("strong")).to_have_text(title)
            expect(summary.locator("small")).to_have_text(
                ["1 línea" if count == 1 else f"{count} líneas", status])
            expect(summary).not_to_contain_text("Tienda de prueba")
            expect(summary).not_to_contain_text(next(iter(self.chat.contacts)))

        for verified, count in [(False, 0), (True, 2)]:
            checkout.update(demo=True, stage="add", verified=verified, count=count)
            page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
            expect(summary.locator("small")).to_have_text([
                f"{count} líneas", "Demo · Compras ficticias", "Para salir, envía !prueba salir"])
            expect(summary.locator(".verified")).to_have_count(0)
        for verified in (False, True):
            checkout.update(demo=False, pilot=True, verified=verified)
            page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
            expect(summary.locator("small")).to_have_text(["2 líneas", "Piloto por RUT · Datos reales"])
            expect(summary.locator(".verified")).to_have_count(0)
            expect(summary).not_to_contain_text("Demo")
        checkout.update(pilot=False)
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        expect(summary.locator("small")).to_have_text(["2 líneas", "Cliente verificado"])
        products = summary.get_by_role("list", name="Productos de la cotización")
        expect(products).to_have_count(0)
        checkout.update(stage="select", lines=[
            dict(name="Cristal 470 cc", amount="10 cajas", pending=True),
            dict(name="Cristal pack lata 350 cc x12", amount="10 packs", pending=False),
        ])
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        rows = products.get_by_role("listitem")
        expect(rows).to_have_count(2)
        expect(rows.first).to_contain_text("Cristal 470 cc")
        expect(rows.first).to_contain_text("10 cajas")
        expect(rows.first).to_contain_text("Por revisar")
        expect(rows.last).to_contain_text("Cristal pack lata 350 cc x12")
        expect(rows.last).to_contain_text("10 packs")
        expect(rows.last).not_to_contain_text("Por revisar")

        composer = page.get_by_label("Mensaje", exact=True)
        details.get_by_role("button", name="Saludo", exact=True).click()
        expect(composer).to_have_value(re.compile("RUT de tu negocio"))
        composer.fill("")
        details.get_by_role("button", name="Ofrecer total", exact=True).click()
        expect(composer).to_have_value(re.compile("¿.*total.*[?]"))

        page.set_viewport_size(dict(width=320, height=640))
        page.locator(".inbox .contact").click()
        page.get_by_role("button", name="Detalles del chat", exact=True).click()
        checkout.update(demo=True, count=3)
        checkout["lines"].append(dict(name="Producto de nombre largo " + "X"*60, amount="", pending=True))
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        expect(summary.get_by_text("Demo · Compras ficticias", exact=True)).to_be_visible()
        expect(summary.get_by_text("!prueba salir", exact=True)).to_be_visible()
        expect(rows).to_have_count(3)
        expect(rows.last).to_contain_text("Falta cantidad")
        self.assertTrue(summary.evaluate("el => el.scrollWidth <= el.clientWidth"))
        checkout.update(demo=False, pilot=True, lines=[], count=0, stage="add")
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        expect(products).to_have_count(0)
        expect(summary.get_by_text("Piloto por RUT · Datos reales", exact=True)).to_be_visible()
        self.assertTrue(summary.evaluate("el => el.scrollWidth <= el.clientWidth"))
        self.chat.gowa.send.assert_not_called()

    def test_takeover_and_quote_formatting(self):
        expect = ui.expect
        phone = next(iter(self.chat.contacts))
        self.chat.key = "test-only"
        self.chat.catalog = Mock(configured=True)
        self.chat.edit(phone, mode="auto")
        body = "*Producto de prueba*\n2*4 unidades\n*Total $7.000*\n<em>literal</em>"
        with self.chat.db.tx() as db:
            db.run("""INSERT INTO qc_messages(phone,remote_id,outgoing,body,ts,author)
                      VALUES (?,?,1,?,?,'erp')""",
                   phone, "old", "[Piloto ERP] " + body, self.chat.started)
        requests = []

        def intercept(route):
            req = route.request
            if req.method == "POST" and req.url != ui.ORIGIN + "/api/login":
                requests.append((req.url, req.post_data_json))
                if req.url != ui.ORIGIN + "/api/contact":
                    return route.abort()
            return self.local_only(route)

        page = self.browser.new_page(viewport=dict(width=320,height=640), color_scheme="dark",
                                     service_workers="block", reduced_motion="reduce")
        page.context.route("**/*", intercept)
        page.set_default_timeout(5000)

        def button(name):
            return page.get_by_role("button", name=name, exact=True)

        page.goto(ui.ORIGIN)
        page.get_by_label("Usuario", exact=True).fill(ui.ENV["CHAT_USERNAME"])
        page.get_by_label("Contraseña", exact=True).fill(ui.ENV["CHAT_PASSWORD"])
        button("Entrar a la bandeja").click()
        snippet = page.locator(".inbox .snippet")
        expect(snippet).to_contain_text("Producto de prueba")
        expect(snippet).not_to_contain_text("[Piloto ERP]")
        page.locator(".inbox .contact").click()
        bubble = page.locator(".bubble.sent")
        expect(bubble.locator("strong")).to_have_text(["Producto de prueba", "Total $7.000"])
        expect(bubble).to_contain_text("2*4 unidades")
        expect(bubble).to_contain_text("<em>literal</em>")
        expect(bubble.locator("em")).to_have_count(0)
        expect(bubble).not_to_contain_text("[Piloto ERP]")
        composer = page.get_by_label("Mensaje", exact=True)
        composer.fill("Borrador privado")
        takeover = button("Tomar chat")
        expect(takeover).to_be_visible()
        self.assertTrue(page.locator(".takeover").evaluate("el => el.scrollWidth <= el.clientWidth"))
        self.assertEqual(requests, [])
        takeover.click()
        expect(button("Manual")).to_have_attribute("aria-pressed", "true")
        expect(takeover).to_have_count(0)
        expect(composer).to_have_value("Borrador privado")
        self.assertEqual(requests, [(ui.ORIGIN+"/api/contact", dict(phone=phone,mode="manual"))])

        # Seed an unsent ERP suggestion. The rendered preview and editable raw copy differ.
        stamp = self.chat.started+1
        with self.chat.db.tx() as db:
            db.run("""INSERT INTO qc_messages(phone,remote_id,outgoing,body,ts,author)
                      VALUES (?,?,0,?,?,'contact')""", phone, "new", "¿Precio?", stamp)
            source = self.chat.latest(phone, 1)[0]["seq"]
            db.run("""INSERT INTO qc_quotes(source,phone,ts,draft,options)
                      VALUES (?,?,?,?,'null')""",source,phone,stamp,body)
        composer.fill("")
        page.set_viewport_size(dict(width=1366, height=768))
        button("Copiloto").click()
        button("Ver borrador").click()
        expect(page.locator(".suggestion p strong")).to_have_text(["Producto de prueba", "Total $7.000"])
        heading = page.locator(".suggestion h4")
        expect(heading).to_have_text("Cotizador · Sin consumo de IA")
        snapshot = self.chat.snapshot

        def interpreted():
            data = snapshot()
            data["contacts"][0]["interpreted"] = True
            return data

        self.enterContext(patch.object(self.chat, "snapshot", side_effect=interpreted))
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        expect(heading).to_have_text("Luna · Cotizador ERP")
        button("Usar borrador").click()
        expect(composer).to_have_value(body)
        self.assertEqual(requests[1:], [(ui.ORIGIN+"/api/contact", dict(phone=phone,mode="copilot"))])
        self.chat.gowa.send.assert_not_called()
        self.chat.catalog.load.assert_not_called()
