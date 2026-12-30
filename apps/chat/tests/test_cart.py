"""Browser checks for a quote with several lines. All external requests are mocked."""
import unittest
from unittest.mock import patch

import main
if __package__:
    from . import test_theme as ui
else:
    import test_theme as ui


@unittest.skipUnless(ui.sync_playwright, "Requiere Playwright")
@unittest.skipUnless((main.OUT / "index.html").is_file(), "Primero ejecuta npm run build")
class CartTests(unittest.TestCase):
    setUp = ui.ThemeTests.setUp
    local_only = ui.ThemeTests.local_only

    def exercise(self, width, height, theme):
        snapshot = self.chat.snapshot

        def state():
            data = snapshot()
            data["erp_configured"] = True
            data["contacts"].append(dict(data["contacts"][0], phone="56900000002", name="Otra tienda"))
            return data

        self.enterContext(patch.object(self.chat, "snapshot", side_effect=state))
        calls = []
        singles = []
        stamp = 1800000000
        items = [dict(id=k, name=name, type="Prueba", barcode=f"0000{k}", price="1000",
                      stock=100, sec=12 if k == 1 else None, step=1)
                 for k, name in [(1,"Harina 1 kg"), (2,"Jugo 2 L"), (3,"Leche 1 L")]]
        verified = "*Harina 1 kg*\n3 cajas\n*Jugo 2 L*\n2 unidades\n*Total $38.000*"
        prices = "*Harina 1 kg*\n$1.000 por unidad · $12.000 por caja\n3 cajas"
        question = "\n¿Quieres el total con impuestos?"
        preview = prices+"\n*Jugo 2 L*\n$1.000 por unidad\n2 unidades"+question
        updated = verified.replace("$38.000", "$40.000")
        single = prices+"\n*Total $36.000*"

        def intercept(route):
            req = route.request
            if req.url == ui.ORIGIN + "/api/catalog":
                query = req.post_data_json["query"]
                result = [item for item in items if query in item["name"]]
                return route.fulfill(json={"items":result, "checked_at":stamp})
            if req.url == ui.ORIGIN + "/api/quote":
                singles.append(req.post_data_json)
                return route.fulfill(json=dict(available=True, units=36, stock=100, checked_at=stamp,
                                               total=36000, body=single, preview_body=prices+question))
            if req.url == ui.ORIGIN + "/api/basket":
                payload = req.post_data_json
                calls.append(payload)
                available = len(calls) > 1
                lines = [dict(line, name=items[line["variant"]-1]["name"],
                              stock=100 if available or i == 0 else 0,
                              available=available or i == 0)
                         for i,line in enumerate(payload["items"])]
                if len(calls) == 3:
                    return route.fulfill(json=dict(lines=lines, total=40000, checked_at=stamp+30,
                                                   available=True, body=updated,
                                                   preview_body=preview.replace("L*\n$1.000", "L*\n$2.000")))
                return route.fulfill(json=dict(lines=lines, total=38000 if available else None,
                                               checked_at=stamp, available=available, preview_body=preview,
                                               body=verified if available else "Sin stock para el jugo."))
            if req.url in (ui.ORIGIN + "/api/suggest", ui.ORIGIN + "/api/send"):
                calls.append(req.url)
                return route.abort()
            return self.local_only(route)

        page = self.browser.new_page(viewport=dict(width=width,height=height), color_scheme=theme,
                                     service_workers="block", reduced_motion="reduce")
        page.context.route("**/*", intercept)
        page.set_default_timeout(5000)
        page.goto(ui.ORIGIN)
        expect = ui.expect

        def button(name):
            return page.get_by_role("button", name=name, exact=True)

        page.get_by_label("Usuario", exact=True).fill(ui.ENV["CHAT_USERNAME"])
        page.get_by_label("Contraseña", exact=True).fill(ui.ENV["CHAT_PASSWORD"])
        button("Entrar a la bandeja").click()
        contacts = page.locator(".inbox .contact")
        contacts.filter(has_text="Tienda de prueba").click()
        draft = "Hola, te comparto los precios."
        composer = page.get_by_label("Mensaje", exact=True)
        composer.fill(draft)
        button("Cotizar").click()
        dialog = page.get_by_role("dialog", name="Cotizar para Melinka")

        def fits():
            self.assertTrue(dialog.evaluate("el => el.scrollWidth <= el.clientWidth"))

        def select(name, amount, label):
            dialog.get_by_label("Nombre o código de barras").fill(name)
            button("Buscar").click()
            dialog.locator(".quote-results button").filter(has_text=name).click()
            dialog.get_by_label("Cantidad de "+label).fill(amount)

        def add(name, amount, label):
            select(name, amount, label)
            button("Agregar otro producto").click()

        def review(total, insert_final):
            body = dialog.locator(".quote-review p")
            expect(dialog.locator(".quote-total")).to_contain_text(total)
            expect(button("Precio unitario")).to_have_attribute("aria-pressed", "true")
            expect(body).to_contain_text("$1.000 por unidad · $12.000 por caja")
            expect(body).to_contain_text(question.strip())
            expect(body).not_to_contain_text(total)
            fits()
            button("Total final").click()
            expect(button("Total final")).to_have_attribute("aria-pressed", "true")
            expect(body).to_contain_text(total)
            expect(body).not_to_contain_text(question.strip())
            if not insert_final:
                button("Precio unitario").click()
                expect(body).not_to_contain_text(total)
            fits()
            button("Insertar en mensaje").click()

        add("Harina", "2", "cajas")
        add("Leche", "4", "unidades")
        button("Quitar Leche 1 L").click()
        add("Jugo", "3", "unidades")
        expect(dialog.locator(".cart li")).to_have_count(2)
        fits()
        button("Editar Harina 1 kg").click()
        expect(dialog.get_by_label("Cantidad de cajas")).to_have_value("2")
        button("Aumentar cantidad").click()
        button("Guardar cambios").click()
        button("Verificar cotización").click()
        expect(dialog.locator(".quote-review")).to_contain_text("Sin stock para el jugo.")
        expect(dialog.locator(".quote-total")).to_have_count(0)
        expect(button("Total final")).to_have_count(0)
        expect(button("Insertar en mensaje")).to_be_disabled()
        fits()
        button("Ajustar").click()
        button("Editar Jugo 2 L").click()
        button("Disminuir cantidad").click()
        button("Verificar 2 productos").click()
        desktop = width > 600
        review("$38.000", insert_final=desktop)
        expect(composer).to_have_value(draft+"\n\n"+(verified if desktop else preview))

        # Reopen without stale totals. The new ERP price applies to the same selection.
        composer.fill("")
        button("Cotizar").click()
        expect(dialog.locator(".cart li")).to_have_count(2)
        expect(dialog.locator(".cart")).to_contain_text("3 cajas de 12")
        expect(dialog.locator(".cart")).to_contain_text("2 unidades")
        expect(dialog).not_to_contain_text("$")
        expect(button("Insertar en mensaje")).to_have_count(0)
        fits()
        button("Volver a verificar").click()
        review("$40.000", insert_final=True)
        expect(composer).to_have_value(updated)

        composer.fill(draft)
        button("Cotizar").click()
        button("Nueva cotización").click()
        expect(dialog.locator(".cart")).to_have_count(0)
        select("Harina", "3", "cajas")
        button("Verificar precio y stock").click()
        review("$36.000", insert_final=not desktop)
        expect(composer).to_have_value(draft+"\n\n"+(prices+question if desktop else single))
        button("Cotizar").click()
        expect(dialog.locator(".cart li")).to_have_count(1)
        button("Volver a verificar").click()
        expect(button("Precio unitario")).to_have_attribute("aria-pressed", "true")
        button("Cerrar").click()
        if desktop:
            button("Marcar como resuelto").click()
            button("Reabrir chat").click()
            expect(button("Marcar como resuelto")).to_be_enabled()
        else:
            button("Volver a bandeja").click()
            contacts.filter(has_text="Otra tienda").click()
            expect(composer).to_have_value("")
            button("Cotizar").click()
            expect(dialog).to_be_visible()
            expect(button("Volver a verificar")).to_have_count(0)
            button("Cerrar").click()
            button("Volver a bandeja").click()
            contacts.filter(has_text="Tienda de prueba").click()
        button("Cotizar").click()
        expect(dialog).to_be_visible()
        expect(button("Volver a verificar")).to_have_count(0)
        self.assertEqual(singles, [dict(phone="56900000001",variant=1,quantity=3,unit="box")]*2)
        self.assertEqual(calls, [
            dict(phone="56900000001",items=[dict(variant=1,quantity=3,unit="box"),
                                            dict(variant=2,quantity=n,unit="unit")]) for n in (3,2,2)
        ])
        self.chat.gowa.send.assert_not_called()
        self.assertEqual(self.chat.usage()["calls"],0)

    def test_cart_desktop(self):
        self.exercise(1366,768,"light")

    def test_cart_mobile(self):
        self.exercise(320,568,"dark")
