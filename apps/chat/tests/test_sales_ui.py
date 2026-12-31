"""Exercise the static build, FastAPI and SQLite with a synthetic ERP."""
import unittest
from unittest.mock import Mock, patch

import erp
import sales

if __package__:
    from . import test_theme as ui
else:
    import test_theme as ui


@unittest.skipUnless(ui.sync_playwright, "Requiere Playwright")
@unittest.skipUnless((ui.main.OUT / "index.html").is_file(), "Primero ejecuta npm run build")
class SalesPanelTests(unittest.TestCase):
    setUp = ui.ThemeTests.setUp
    local_only = ui.ThemeTests.local_only

    def check_sales(self, width, theme):
        expect = ui.expect
        page = self.browser.new_page(viewport=dict(width=width,height=800),color_scheme=theme,
                                     service_workers="block",reduced_motion="reduce")
        page.set_default_timeout(4500)
        page.context.grant_permissions(["clipboard-read","clipboard-write"],origin=ui.ORIGIN)
        stamp = 1800000000
        sample = dict(id=51,name='Bebida de ejemplo 900 cc',type='Prueba',barcode='000051',
                      price='1500',stock=24,price_at=stamp,stock_at=stamp,sec=12,step=12)
        product = dict(variant_id=51,purchase_days=5,days_since=12,cadence_days=11,typical_quantity=12)
        store = dict(id=44,name='Mercado de prueba',last_date='2026-11-29',days_since=12,purchase_days=7,
                     cadence_days=10,priority='high',reason='Revisar reposición.',products=[product])
        catalog = self.chat.catalog = Mock(configured=True)
        catalog.load.return_value = dict(checked_at=stamp,items=[sample])
        catalog.opportunities.return_value = dict(company_id=3,office_id=1,days=180,as_of='2026-12-11',
            clients=[store,dict(store,id=45,name='Almacén B',priority='low')])
        line = dict(refs=[erp._ref(sample)],quantity=1,unit='box')
        prepared = sales.prepare(catalog,dict(stage='total',cart=[line],prices=['1500']))
        with self.chat.db.tx():
            sales.record(self.chat.db,12,next(iter(self.chat.contacts)),stamp,prepared)
        writes = []

        def observe(route):
            req = route.request
            path = req.url.removeprefix(ui.ORIGIN+'/api/')
            if req.method=='POST' and path!='login':
                writes.append((path,req.post_data_json))
            return self.local_only(route)

        page.context.route("**/*",observe)
        page.goto(ui.ORIGIN)
        page.get_by_label("Usuario",exact=True).fill(ui.ENV["CHAT_USERNAME"])
        page.get_by_label("Contraseña",exact=True).fill(ui.ENV["CHAT_PASSWORD"])

        def button(name):
            return page.get_by_role('button',name=name,exact=True)

        def open_row():
            if width<=760:
                page.locator('.sales-rows button').first.click()

        def check_size():
            for selector in ('header','dialog','.sales'):
                self.assertTrue(page.locator(selector).evaluate('el=>el.scrollWidth<=el.clientWidth'),selector)

        button("Entrar a la bandeja").click()
        button('Ventas').click()
        expect(page.locator('.sales-rows button')).to_have_count(2)
        page.get_by_label('Buscar cliente').fill('mercado')
        expect(page.locator('.sales-rows button')).to_have_count(1)
        open_row()
        expect(page.get_by_text('Revisar reposición.')).to_be_visible()
        check_size()
        page.get_by_label('Saludo para revisar').fill('Hola, ¿te ayudo a cotizar?')
        button('Copiar').click()
        expect(page.get_by_text('Copiado')).to_be_visible()
        self.assertEqual(page.evaluate('navigator.clipboard.readText()'),'Hola, ¿te ayudo a cotizar?')
        button('Pedidos').click()
        expect(page.locator('.sales-rows button')).to_have_count(1)
        open_row()
        button('Aprobar').click()
        self.assertEqual(writes,[])
        button('Confirmar aprobación').click()
        summary = page.get_by_label('Resumen para preparar la OC')
        expect(summary).to_be_visible()
        self.assertIn('$18.000',summary.input_value())
        button('Copiar').click()
        expect(page.get_by_text('Copiado')).to_be_visible()
        self.assertEqual(page.evaluate('navigator.clipboard.readText()'),summary.input_value())
        self.assertEqual(writes,[('orders',{'action':'approve','id':12})])
        check_size()
        button('Aprendizaje').click()
        page.get_by_label('Cómo lo pide el cliente').fill('bebida grande')
        page.get_by_label('Producto en el ERP').fill('bebida')
        button('Buscar').click()
        page.locator('.sales .quote-results button').click()
        button('Confirmar asociación').click()
        expect(button('Eliminar bebida grande')).to_be_visible()
        self.assertEqual(writes[-1],('aliases',dict(phrase='bebida grande',variant=51)))
        button('Eliminar bebida grande').click()
        button('Cancelar').click()
        check_size()
        button('Eliminar bebida grande').click()
        button('Confirmar eliminación').click()
        expect(page.get_by_text('Expresiones guardadas (0)')).to_be_visible()
        self.assertEqual(writes[-1],('aliases/remove',{'id':1}))
        button('Cerrar').click()
        expect(page.get_by_role('dialog')).to_have_count(0)
        self.chat.gowa.send.assert_not_called()

    def test_sales_desktop(self):
        self.check_sales(1366,'light')

    def test_sales_mobile(self):
        self.check_sales(320,'dark')


    def test_static_preview_disables_sales(self):
        state = dict(self.chat.snapshot(),preview=True)
        self.enterContext(patch.object(self.chat,'snapshot',return_value=state))
        self.chat.catalog = Mock(configured=True)
        page = self.browser.new_page(service_workers='block')
        page.context.route("**/*",self.local_only)
        page.goto(ui.ORIGIN)
        page.get_by_label("Usuario",exact=True).fill(ui.ENV["CHAT_USERNAME"])
        page.get_by_label("Contraseña",exact=True).fill(ui.ENV["CHAT_PASSWORD"])
        page.get_by_role('button',name='Entrar a la bandeja',exact=True).click()
        ui.expect(page.get_by_role('button',name='Ventas',exact=True)).to_be_disabled()
        self.chat.catalog.opportunities.assert_not_called()
        self.chat.catalog.load.assert_not_called()
