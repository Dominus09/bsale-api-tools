"""Choose a brand in a pending six-line quote using only the simulated ERP and GOWA."""
import re
from unittest import TestCase

import catalog
if __package__:
    from . import test_order_sequence as flow
else:
    import test_order_sequence as flow


class BrandOptionsTests(TestCase):
    send = flow.OrderedQuoteTests.send
    view = flow.OrderedQuoteTests.view
    cart = flow.OrderedQuoteTests.cart
    tearDown = flow.OrderedQuoteTests.tearDown  # Also checks zero AI requests and usage.

    def setUp(self):
        flow.OrderedQuoteTests.setUp(self)
        names = ('Alba', 'Brisa', 'Cielo', 'Duna', 'Estela', 'Faro', 'Gota', 'Hoja', 'Isla')
        oils = [row for row in self.items if row['name'].startswith('ACEITE ')]
        self.oils = dict(zip(names, oils, strict=True))
        for name, row in self.oils.items():
            row.update(name=f'ACEITE {name.upper()} 900 CC (SEC 12)', type='Aceite')
        snapshot = self.catalog.load.return_value
        self.catalog.load.side_effect = lambda **kwargs: catalog._current(snapshot, self.time.return_value)
        for text in (flow.RUT, flow.NAMES, flow.COUNTS, 'la normal', '350', 'sí dale', 'normal'):
            self.send(text)
        self.first_five = self.cart()[:5]
        self.assert_order()

    def assert_order(self):
        cart = self.cart()
        self.assertEqual(cart[:5], self.first_five)
        self.assertEqual([row['quantity'] for row in cart], [12, 24, 240, 20, 120, 12])
        self.assertEqual([row['unit'] for row in cart], ['unit']*3 + ['pack', 'unit', 'unit'])

    def ask_brands(self):
        menu = self.send('que  marca tienes?')
        self.assert_order()  # The question must never insert a seventh product called "marca".
        self.assertNotIn('atun', menu.casefold())
        self.assertNotIn('atún', menu.casefold())
        self.assertNotIn('Subtotal', menu)
        return menu

    def brand_at(self, menu, number):
        # Follow the actual menu order, independent of how the ERP rows were sorted.
        line = next((s for s in menu.splitlines() if re.search(rf'(?<!\d){number}[.):\-]', s)), '')
        names = [name for name in self.oils if name.casefold() in line.casefold()]
        self.assertEqual(len(names), 1, menu)
        return names[0]

    def test_number_selects_displayed_brand_and_total_waits_for_confirmation(self):
        brand = self.brand_at(self.ask_brands(), 2)
        preview = self.send('2')
        self.assert_order()
        self.assertEqual(self.cart()[-1]['refs'][0][0], self.oils[brand]['id'])
        self.assertIn(brand.casefold(), preview.casefold())
        self.assertIn('$1.000', preview)
        self.assertNotIn('Subtotal', preview)
        self.assertNotIn('$428.000', preview)
        self.assertNotIn('$428.000', self.send('listo'))
        total = self.send('si dale')
        self.assert_order()
        self.assertEqual(total.count('Subtotal'), 6)
        self.assertIn('$428.000', total)

    def test_only_available_formats_are_offered_and_brand_name_selects_one(self):
        now = self.time.return_value
        self.oils['Alba'].update(stock_at=now-7201)
        self.oils['Brisa'].update(price=None)
        self.oils['Cielo'].update(step=24)
        self.oils['Duna'].update(stock=11)
        self.oils['Estela'].update(price_at=now-86401)
        self.oils['Faro'].update(stock=None)
        self.oils['Gota'].update(stock=0)
        menu = self.ask_brands().casefold()
        for brand in self.oils:
            self.assertEqual(brand.casefold() in menu, brand in ('Hoja', 'Isla'), menu)
        preview = self.send('hoja')
        self.assert_order()
        self.assertIn('hoja', preview.casefold())
        self.assertIn('$1.000', preview)
        self.assertEqual(self.cart()[-1]['refs'][0][0], self.oils['Hoja']['id'])

    def test_lost_stock_does_not_redirect_a_number_to_another_brand(self):
        brand = self.brand_at(self.ask_brands(), 1)
        self.oils[brand]['stock'] = 0
        self.send('1')
        self.assert_order()
        self.assertTrue(self.view()['checkout']['lines'][-1]['pending'])
        self.assertNotIn('$428.000', self.send('total'))

    def test_page_navigation_uses_the_latest_displayed_numbering(self):
        first = self.brand_at(self.ask_brands(), 1)
        second = self.brand_at(self.send('más'), 1)
        self.assertNotEqual(first, second)
        self.assertEqual(self.brand_at(self.send('anterior'), 1), first)
        self.assertEqual(self.brand_at(self.send('más'), 1), second)
        self.send('la 1 porfa')
        self.assert_order()
        self.assertEqual(self.cart()[-1]['refs'][0][0], self.oils[second]['id'])

    def test_changed_price_needs_another_selection(self):
        brand = self.brand_at(self.ask_brands(), 1)
        self.oils[brand]['price'] = '1100'
        refreshed = self.send('1')
        self.assertIn('$1.100', refreshed)
        self.assertTrue(self.view()['checkout']['lines'][-1]['pending'])
        self.assertEqual(self.brand_at(refreshed, 1), brand)
        self.assertIn('$1.100', self.send('1'))
        self.assert_order()
        self.assertFalse(self.view()['checkout']['lines'][-1]['pending'])

    def test_brand_then_volume_keeps_the_brand_filter(self):
        self.oils['Alba'].update(name='ACEITE HOJA 1 LT (SEC 12)')
        self.ask_brands()
        narrowed = self.send('tienes hoja?').casefold()
        self.assertIn('hoja 1 lt', narrowed)
        self.assertIn('hoja 900 cc', narrowed)
        self.assertNotIn('brisa', narrowed)
        self.assertTrue(self.view()['checkout']['lines'][-1]['pending'])
        self.assertIn('hoja 900 cc', self.send('la de 900 cc').casefold())
        self.assertEqual(self.cart()[-1]['refs'][0][0], self.oils['Hoja']['id'])
        self.assert_order()

    def test_volume_question_then_brand_uses_the_same_pending_line(self):
        self.oils['Hoja'].update(name='ACEITE HOJA 1 LT (SEC 12)')
        first = self.send('qué marcas tienes de 1 litro?').casefold()
        self.assertIn('hoja 1 lt', first)
        self.assertNotIn('900 cc', first)
        self.send('alba')
        self.assertTrue(self.view()['checkout']['lines'][-1]['pending'])
        menu = self.send('qué marcas tienes de 900 cc?').casefold()
        self.assertNotIn('hoja 1 lt', menu)
        self.assertIn('alba 900 cc', menu)
        self.assert_order()
        self.send('quiero de la marca Alba')
        self.assertEqual(self.cart()[-1]['refs'][0][0], self.oils['Alba']['id'])
        self.assert_order()

    def test_stock_cannot_decide_an_ambiguous_brand(self):
        self.oils['Alba'].update(name='ACEITE HOJA 1 LT (SEC 12)', stock=0)
        menu = self.send('hoja').casefold()
        self.assertNotIn('hoja 1 lt', menu)
        self.assertIn('hoja 900 cc', menu)
        self.assertTrue(self.view()['checkout']['lines'][-1]['pending'])
        self.send('1')
        self.assertEqual(self.cart()[-1]['refs'][0][0], self.oils['Hoja']['id'])
        self.assert_order()

    def test_variety_after_brand_and_volume_does_not_switch_brand(self):
        self.oils['Alba'].update(name='ACEITE HOJA VEGETAL 900 CC (SEC 12)')
        self.oils['Brisa'].update(name='ACEITE BRISA VEGETAL 900 CC (SEC 12)')
        self.send('qué marcas tienes de 900 cc?')
        self.assertEqual(self.send('quiero marca Hoja').casefold().count('aceite hoja'), 2)
        preview = self.send('el vegetal')
        self.assertIn('Hoja Vegetal', preview)
        self.assertEqual(self.cart()[-1]['refs'][0][0], self.oils['Alba']['id'])
        self.assert_order()

    def test_no_eligible_oil_keeps_the_order_and_offers_a_way_to_continue(self):
        for row in self.oils.values():
            row['stock'] = 0
        for question in ('qué marcas tienes', 'que aceites hay?', 'más'):
            menu = self.send(question)
            self.assertIn('12 unidades de Aceite', menu)
            self.assertIn('!prueba quitar 6', menu)
            self.assertNotIn('$', menu)
            self.assert_order()
        self.send('quitar 6')
        self.assertEqual(self.cart(), self.first_five)

    def test_compare_only_same_volume_and_keep_all_six_lines(self):
        self.oils['Gota'].update(name='ACEITE GOTA 250 CC (SEC 12)',price='100')
        self.oils['Isla'].update(price='850')
        self.oils['Brisa'].update(price='750',stock=0)
        self.assertIn('tamaño',self.send('¿cuál es el más barato?'))
        reply=self.send('la más económica de 900 cc')
        self.assertIn('Isla',reply)
        self.assertIn('$850 por unidad',reply)
        self.assertNotIn('Gota',reply)
        self.assertNotIn('Brisa',reply)
        self.assertTrue(self.view()['checkout']['lines'][-1]['pending'])
        self.send('1')
        self.assert_order()
        self.assertEqual(self.cart()[-1]['refs'][0][0],self.oils['Isla']['id'])
