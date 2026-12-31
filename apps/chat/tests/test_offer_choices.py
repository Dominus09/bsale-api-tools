"""Restock replies against a synthetic ERP snapshot, without model or network calls."""
from copy import deepcopy
from unittest import TestCase
from unittest.mock import Mock

import checkout
import erp
import identity
import offer_choices


class OfferChoices(TestCase):
    def setUp(self):
        now = 1800000000
        self.rows = [dict(id=i, name=name, type='Bebida', sec=sec, step=sec, price='800', price_at=now,
                          stock=240, stock_at=now, barcode='000'+str(i))
                     for i, (name, sec) in enumerate((('CRISTAL LATA 470 CC', 24),
                                                     ('VITAL 600 CC', 12),
                                                     ('BUDWEISER LATA 470 CC', 24)), 11)]
        self.catalog = Mock()
        self.catalog.load.return_value = dict(items=self.rows, checked_at=now)
        self.state = dict(verified=True, stage='add', cart=[], suggestions=erp._choices(self.rows),
                          suggestion_prices=[r['price'] for r in self.rows])

    def answer(self, text):
        self.assertTrue(offer_choices.handles(self.state, text), text)
        before = deepcopy(self.state)
        reply = offer_choices.answer(self.catalog, self.state, text, checkout._resolve)
        self.assertEqual(self.state, before, text)
        return reply

    def check_cart(self, text, expected):
        self.catalog.load.reset_mock()
        reply = self.answer(text)
        self.catalog.load.assert_called_once_with(fresh=True)
        self.assertNotIn('suggestions', reply.options)
        self.assertNotIn('suggestion_prices', reply.options)
        self.assertEqual([(x['refs'][0][0], x['quantity'], x['unit']) for x in reply.options['cart']],
                         expected, (text, reply.body))
        self.assertNotIn('Total con impuestos', reply.body)
        return reply

    def test_multiple_picks_share_only_an_explicit_unit(self):
        for phrase in ('del primero dame 2 cajas y del tercero una', 'del 1 dos cajas y del 3 una',
                       'del primero 2’cajas, de la tercera una porfa',
                       'dame dos cajas de la primera y una caja de la opción 3'):
            reply = self.check_cart(phrase, [(11, 2, 'box'), (13, 1, 'box')])
            self.assertIn('48 unidades', reply.body)
            self.assertIn('caja de 24 unidades', reply.body)
        self.check_cart('del tercero 24 unidades y de la primera dos cajas',
                        [(13, 24, 'unit'), (11, 2, 'box')])

    def test_name_number_and_contextual_quantity(self):
        for text in ('de la Cristal 2 cajas', 'La Cristal dos cajas porfa', '2 cajas de la opción 1'):
            self.check_cart(text, [(11, 2, 'box')])
        for text in ('el segundo', 'la segunda', 'la 2', 'opción 2', '2)', 'Vital'):
            reply = self.check_cart(text, [(12, None, None)])
            self.assertIn('Cuántas cajas', reply.body)
        self.state.pop('suggestion_prices')  # A menu opened before the update.
        self.check_cart('1', [(11, None, None)])

    def test_each_means_every_shown_product_once(self):
        self.check_cart('dos cajas de cada uno', [(i, 2, 'box') for i in (11, 12, 13)])
        self.rows.append(dict(self.rows[0], id=14))
        self.check_cart('agrégame una caja de cada una', [(i, 1, 'box') for i in (11, 12, 13)])

    def test_no_guess_for_multiple_formats_or_conflicting_messages(self):
        self.state['suggestions'][2][1] = 'CRISTAL ULTRA LATA 470 CC'
        for text in ('de la Cristal 2 cajas', 'la primera o la segunda', 'la 4', 'la primera y la primera',
                     'del primero 2 cajas y del primero una', 'uno de cada uno', 'no quiero la primera',
                     'si hay del primero dame dos cajas', 'del primero 1,5 cajas', 'del primero -2 cajas',
                     '.5 cajas de la opción 1',
                     'del tercero 2 cajas?', 'del segundo 2 cajas y una de otro producto',
                     'del primero dos cajas y del tercero', 'del primero 2 cajas y del tercero cero'):
            self.assertEqual(self.answer(text).options, self.state, text)
        self.catalog.load.assert_not_called()

    def test_ordinary_orders_edits_and_active_cart_use_existing_flow(self):
        for text in ('dame 1 caja de Cristal', '2 cajas de Escudo y 10 packs de Cristal', 'listo',
                     '¿cuándo llega?', 'cambia el primero a dos cajas', 'saca la segunda', 'sí dale'):
            self.assertFalse(offer_choices.handles(self.state, text), text)
            self.assertIsNone(offer_choices.answer(self.catalog, self.state, text, checkout._resolve))
        self.state['cart'] = [dict(refs=[self.state['suggestions'][0]], quantity=1, unit='box')]
        self.assertFalse(offer_choices.handles(self.state, 'el primero'))
        self.catalog.load.assert_not_called()

    def test_all_or_nothing_if_price_stock_or_format_changed(self):
        original = self.rows[-1]
        for change in (dict(price='801'), dict(price=None), dict(price_at=1), dict(stock=24),
                       dict(stock_at=1), dict(stock=None), dict(sec=12), dict(id=99), dict(barcode='123')):
            self.rows[-1] = dict(original, **change)
            reply = self.answer('dos cajas de cada uno')
            self.assertEqual(reply.options, self.state, change)
            self.assertNotIn('Total con impuestos', reply.body)
        self.rows[-1] = dict(original, price='800.00')
        self.check_cart('del tercero 2 cajas', [(13, 2, 'box')])

    def test_no_invented_pack_or_implicit_rounding(self):
        self.rows[0].update(name='CRISTAL PACK X12 350 CC', sec=2, step=2)
        self.state['suggestions'] = erp._choices(self.rows)
        for text in ('del primero 6 unidades', 'del primero 5 packs', 'del segundo 2 packs'):
            self.assertEqual(self.answer(text).options, self.state)
        self.check_cart('del primero 6 packs', [(11, 6, 'pack')])

    def batch_menu(self):
        self.phone, self.rut = '56900000001', '12345678-5'
        self.catalog.customer.return_value = dict(verified=True, variants=[11, 12, 13])
        menu = checkout.batch(self.catalog, self.phone, [identity.RECEIVED], rut=self.rut)
        self.assertEqual(menu.options['suggestion_prices'], ['800'] * 3)
        self.catalog.reset_mock()
        return menu.options

    def batch(self, state, *texts):
        interpreter = Mock(side_effect=AssertionError('Menu replies are local'))
        return checkout.batch(self.catalog, self.phone, list(texts), state,
                              profile_rut=self.rut, interpreter=interpreter)

    def test_batch_rechecks_access_and_asks_only_for_the_missing_quantity(self):
        state = self.batch_menu()
        reply = self.batch(state, 'opción 1')
        self.catalog.customer.assert_called_once_with(self.rut, self.phone)
        self.assertIn('Cuántas cajas', reply.body)
        self.assertNotIn('suggestion_prices', reply.options)
        quote = self.batch(reply.options, '2 cajas')
        self.assertIn('48 unidades', quote.body)
        self.assertEqual(len(quote.options['cart']), 1)

    def test_batch_expired_profile_never_resolves_the_menu(self):
        state = self.batch_menu()
        self.catalog.customer.return_value = dict(verified=False, variants=[])
        reply = self.batch(state, 'del primero dame 2 cajas y del tercero una')
        self.assertNotIn('Cristal', reply.body)
        self.assertNotIn('suggestions', reply.options)
        self.assertNotIn('suggestion_prices', reply.options)
        self.assertFalse(reply.options['cart'])
        self.catalog.load.assert_not_called()

    def test_batch_never_partially_accepts_a_price_change(self):
        state = self.batch_menu()
        self.rows[2]['price'] = '950'
        reply = self.batch(state, 'dos cajas de cada uno')
        self.assertIn('precio', reply.body)
        self.assertFalse(reply.options['cart'])
        self.catalog.load.assert_called_once_with(fresh=True)

    def test_batch_options_in_one_message_or_two_share_one_snapshot(self):
        for texts in (('del primero 2 cajas y del tercero una',),
                      ('del primero 2 cajas', 'y del tercero una'),
                      ('2 cajas de la opción 1', 'una caja de la opción 3')):
            state = self.batch_menu()
            reply = self.batch(state, *texts)
            self.catalog.load.assert_called_once_with(fresh=True)
            self.assertEqual([(x['refs'][0][0], x['quantity']) for x in reply.options['cart']],
                             [(11, 2), (13, 1)], texts)

    def test_batch_mixed_new_order_and_menu_do_not_silently_drop_a_line(self):
        for pick in ('1', 'la primera'):
            state = self.batch_menu()
            reply = self.batch(state, pick, '2 cajas de Escudo')
            self.assertFalse(reply.options['cart'])
            self.assertIn('suggestions', reply.options)
