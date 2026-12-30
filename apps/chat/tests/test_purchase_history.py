"""Invoice detail formatting, page boundaries and conversational routing."""
import unittest
from datetime import datetime
from unittest.mock import patch

import purchase_history as history


class PurchaseHistoryTests(unittest.TestCase):
    def test_history_phrases_and_pages(self):
        for text in (
            'Historial', 'historial de pedidos', 'Quiero ver mi historial de compras porfa',
            '¿Me muestras mis últimas compras?', 'mis 3 últimas compras facturadas',
            'mi pedido anterior',
            'Hola! ¿Puedes mostrarme los últimos tres pedidos, por favor?',
            '¿Qué he comprado últimamente?', 'qué compré', 'dame mis facturas anteriores',
        ):
            with self.subTest(text=text):
                self.assertEqual(history.page_for(text),1)
        for text in ('mi última compra', 'qué compré la última vez?', 'Último pedido',
                     'qué compré en mi último pedido', '¿Qué fue lo último que pedí?'):
            with self.subTest(text=text):
                self.assertEqual(history.page_for(text),0)
        self.assertEqual(history.page_for('!prueba historial 2'),2)
        self.assertEqual(history.page_for('Historial de compras página 3 porfa'),3)

    def test_advice_uses_past_purchases_as_context_not_a_request_for_full_invoices(self):
        for text in ('que me recomiendas de mis compras anteriores?',
                     '¿Qué puedes recomendarme de mi pedido anterior?',
                     '¿Qué me sugieres según mis últimas compras?',
                     'Recomiéndame algo de lo que llevo siempre',
                     'Sugerencias', '¿Qué me conviene reponer?'):
            with self.subTest(text=text):
                self.assertTrue(history.wants_advice(text))
                self.assertIsNone(history.page_for(text))

    def test_does_not_swallow_orders_or_disclose_other_accounts(self):
        for text in ('', 'sí, dale', 'total', 'sugerencias', 'qué me recomiendas', '1', '3 cajas',
                     'mis compras y 2 packs', 'agrega 10 cajas de la última compra',
                     'historial de otro negocio', 'no me muestres el historial',
                     'historial 2 cajas', 'historial -2', 'historial 0', 'historial 3.2',
                     'repite mi pedido anterior', 'mi historial y quita el producto 3',
                     'quiero mi pedido anterior pero sin bebidas', 'historial 12.345.678-5'):
            with self.subTest(text=text):
                self.assertIsNone(history.page_for(text))

    def test_formatted_quantities_are_billed_not_converted(self):
        invoice = dict(date='2026-11-11',items=[
            dict(name='CRISTAL LATA 470 CC (SEC 24)',quantity='240'),
            dict(name='CRISTAL PACK LATA 350 CC X 12 UNID (SEC 2)',quantity='8'),
            dict(name='PACK DE JUGO X6',quantity='1'),
            dict(name='Agua mineral 2 L',quantity='1.000'),
            dict(name='Granel',quantity='1234.50000')])
        result = history.render([invoice],1)
        self.assertIn('11/11/2026',result)
        self.assertIn('Cristal lata 470 cc · 240 unidades',result)
        self.assertIn('Cristal pack lata 350 cc x12 · 8 packs',result)
        self.assertIn(' · 1 pack\n',result)
        self.assertIn(' · 1 unidad\n',result)
        self.assertIn('1.234,5 unidades',result)
        self.assertIn('sin descontar devoluciones',result)
        for omitted in ('SEC','caja','$','Demo'):
            self.assertNotIn(omitted,result)

    def test_overview_only_lists_three_dates_and_line_counts(self):
        item = dict(name='Producto reservado',quantity='7489',price='$9666')
        invoices = [dict(date=f'2026-12-0{day}',id='id-privado',items=[item]*count)
                    for day,count in [(1,2),(3,500),(2,12),(4,1)]]
        summary = history.overview(invoices)
        self.assertEqual(summary.splitlines()[1:4], [
            '• 04/12/2026 · 1 línea','• 03/12/2026 · 500 líneas','• 02/12/2026 · 12 líneas'])
        self.assertIn('!prueba historial',summary)
        self.assertLess(len(summary),180)
        for omitted in ('01/12/2026','Producto reservado','7489','$','id-privado'):
            self.assertNotIn(omitted,summary)
        self.assertIn('No encontré',history.overview([]))
        self.assertIn('Producto reservado',history.render(invoices,1))

    def test_decorative_stars_leave_names_and_multipliers_intact(self):
        names = ['SPRITE* DESECHABLE 3 L (SEC 6)','COCA COLA* ZERO LATA 350 CC',
                 'COCA COLA* PACK X 12 UNID 350 CC (SEC 2)', 'JUGO 6*200 ML',
                 'AGUA 4 * 500 ML','BEBIDA* 1,5 L','JUGO PACK * 6 200 ML']
        result = history.render([dict(date='2026-12-01',
                                      items=[dict(name=name,quantity='2') for name in names])],1)
        for expected in ('Sprite Desechable 3 L', 'Coca Cola Zero lata 350 cc',
                         'Coca Cola pack x12 350 cc · 2 packs','Jugo 6×200 ml',
                         'Agua 4×500 ml','Bebida 1,5 L','Jugo pack x6 200 ml · 2 packs'):
            self.assertIn(expected,result)
        self.assertNotIn('Sprite×',result)
        self.assertNotIn('Cola×',result)

    def test_only_latest_three_and_one_on_singular_request(self):
        invoices = [dict(date=f'2026-11-0{day}',items=[dict(name=f'Producto {day}',quantity='8')])
                    for day in [1,3,4,2]]
        result = history.render(invoices,1)
        self.assertNotIn('Producto 1',result)
        self.assertLess(result.index('Producto 4'),result.index('Producto 3'))
        self.assertLess(result.index('Producto 3'),result.index('Producto 2'))
        last = history.render(invoices,0)
        self.assertIn('Producto 4',last)
        self.assertNotIn('Producto 3',last)
        self.assertIn('!prueba historial',last)
        self.assertNotIn('Producto',history.render(invoices,3))
        self.assertIn('No encontré',history.render([],1))

    def test_long_invoice_continuations_do_not_mix_or_omit_lines(self):
        lines = [dict(name=f'Producto {i:03d} ' + '🧃'*180,quantity='2') for i in range(40)]
        invoices = [
            dict(date='2026-12-02',items=lines),
            dict(date='2026-12-01',items=[dict(name='Otra compra',quantity='1')])]
        body = history.render(invoices,0)
        page = 1
        pages = []
        while True:
            self.assertLessEqual(len(body.encode('utf-16-le'))//2,1650)
            pages.append(body)
            if 'Otra compra' in body:
                self.assertNotIn('Producto',body)
                break
            self.assertIn('02/12/2026',body)
            self.assertIn(f'!prueba historial {page+1}',body)
            page += 1
            self.assertLess(page,50)
            body = history.render(invoices,page)
        for i in range(len(lines)):
            self.assertEqual(' '.join(pages).count(f'Producto {i:03d}'),1)

    def test_demo_only_contains_fictitious_relative_dates(self):
        with patch.object(history,'datetime') as clock:
            clock.now.return_value = datetime(2027,1,4,0,15)
            purchases = history.demo_purchases()
            clock.now.assert_called_once_with(history._SANTIAGO)
        self.assertEqual(len(purchases),3)
        result = history.render(purchases,1,demo=True)
        self.assertTrue(result.startswith('*Demo · Compras ficticias*'))
        self.assertIn('29/12/2026',result)
        self.assertIn('8 packs',result)
        self.assertNotIn('$',result)
