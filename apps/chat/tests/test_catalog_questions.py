"""Replay WhatsApp catalog questions with the local ERP and transport doubles."""
from unittest import TestCase

import checkout
import product_options

if __package__:
    from . import test_luna_dialogue as flow
else:
    import test_luna_dialogue as flow


REQUEST = 'quiero 2 cajas de aceite de cual tienes ?'
FOLLOW_UP = 'que aceite tienes ?'


class CatalogQuestions(TestCase):
    send = flow.LunaDialogue.send
    view = flow.LunaDialogue.view
    cart = flow.LunaDialogue.cart
    amounts = flow.LunaDialogue.amounts

    def setUp(self):
        flow.LunaDialogue.setUp(self)
        prices = {self.oil['id']: '2000', 301: '2210', 302: '2550'}
        for item in self.items:
            if item['id'] in prices:
                item['price'] = prices[item['id']]

        self.send('cambiar rut')
        self.catalog.reset_mock()
        self.catalog.customer.return_value = dict(verified=False, variants=[])
        self.assertIn('RUT', self.send('hola hola', 'hola hola'))
        self.assertIn('Melinka', self.send(flow.RUT))
        self.assertFalse(self.view()['checkout']['verified'])

    def tearDown(self):
        self.catalog.history.assert_not_called()
        flow.LunaDialogue.tearDown(self)  # no model, network or metered calls

    def assert_oil_menu(self, reply, previous=()):
        for label in ('2 cajas', 'Smartprice 900 cc', 'Bonanza', 'Miraflores',
                      '$2.000 por unidad', '$24.000 por caja de 12 unidades'):
            self.assertIn(label, reply)
        self.assertNotIn('Aceite Prueba', reply)  # no stock
        self.assertNotIn('Atun', reply)
        self.assertNotIn('aceite cual', reply.lower())
        cart = self.cart()
        self.assertEqual(cart[:-1], list(previous))
        self.assertEqual((cart[-1]['query'], cart[-1]['quantity'], cart[-1]['unit']),
                         ('aceite', 2, 'box'))
        self.assertEqual(self.view()['checkout']['stage'], 'select')

    def test_screenshot_repeated_question_then_named_choice_and_total(self):
        self.assert_oil_menu(self.send(REQUEST))
        self.assert_oil_menu(self.send(FOLLOW_UP))
        quote = self.send('el smartprice porfa')
        self.assertEqual(self.amounts(), [(self.oil['id'], 2, 'box')])
        self.assertIn('2 cajas de 12 unidades (24 unidades)', quote)
        self.assertNotIn('Total con impuestos', quote)
        self.assertIn('total', self.send('listo').lower())
        self.assertIn('Total con impuestos $48.000', self.send('dale'))

    def test_comparing_prices_does_not_select_or_replace_a_previous_item(self):
        self.send('1 caja de Cristal clásica 470')
        previous = self.cart()
        self.assert_oil_menu(self.send(REQUEST), previous)
        self.assert_oil_menu(self.send(FOLLOW_UP), previous)
        before = self.cart()
        answer = self.send('¿cuál es el más barato?')
        self.assertIn('Smartprice', answer)
        self.assertNotIn('Bonanza', answer)
        self.assertEqual(self.cart(), before)
        self.send('1')
        self.assertEqual(self.amounts(), [(1, 1, 'box'), (self.oil['id'], 2, 'box')])
        self.assertIn('Total con impuestos $72.000', self.send('total'))

    def test_both_messages_in_one_poll_are_one_request(self):
        self.assert_oil_menu(self.send(REQUEST, FOLLOW_UP))
        self.send('el bonanza porfa')
        self.assertEqual(self.amounts(), [(301, 2, 'box')])
        self.assertIn('Total con impuestos $53.040', self.send('total'))

    def test_generic_follow_up_in_the_same_poll_is_not_merchandise(self):
        self.assert_oil_menu(self.send('2 cajas de aceite','¿qué marcas tienes?'))

    def test_question_inside_an_order_keeps_the_other_product(self):
        reply = self.send(REQUEST+' y 1 caja de Cristal clásica 470')
        self.assertIn('Smartprice',reply)
        self.assertEqual([line['quantity'] for line in self.cart()],[2,1])
        self.send('el smartprice')
        self.assertEqual(self.amounts(),[(self.oil['id'],2,'box'),(1,1,'box')])
        self.assertIn('Total con impuestos $72.000',self.send('total'))

    def test_request_and_repetition_together_with_rut_only_open_one_line(self):
        self.send('cambiar rut')
        self.assert_oil_menu(self.send(flow.RUT, REQUEST, FOLLOW_UP))

    def test_follow_up_refreshes_availability_for_the_full_quantity(self):
        self.assert_oil_menu(self.send(REQUEST))
        self.oil['stock'] = 23  # one bottle short of two cases
        answer = self.send(FOLLOW_UP)
        self.assertNotIn('Smartprice', answer)
        self.assertIn('1. Aceite Bonanza', answer)
        self.send('1')
        self.assertEqual(self.amounts(), [(301, 2, 'box')])

    def test_colloquial_questions_preserve_quantity_and_category(self):
        for text in ('2 cajas de aceite, cuáles tienes?',
                     'necesito dos cajas de aceite de cuál tienes?',
                     'necesito 2 cajas de aceite, ¿de qué marcas tienes?',
                     'Luna, quiero 2 cajas de aceite, ¿qué marcas te quedan porfa?',
                     '2 cajas de aceite qué marcas hay?'):
            with self.subTest(text=text):
                self.send(flow.RUT)
                self.assert_oil_menu(self.send(text))

    def test_question_before_identification_is_deferred_and_deduplicated(self):
        self.send('cambiar rut')
        self.catalog.reset_mock()
        for text in (REQUEST,FOLLOW_UP):
            self.assertIn('RUT',self.send(text))
        self.catalog.load.assert_not_called()
        self.assert_oil_menu(self.send(flow.RUT))
        self.send('me quedo con el Bonanza nomás')
        self.assertEqual(self.amounts(),[(301,2,'box')])

    def test_refresh_repairs_only_the_broken_pending_pair_from_the_previous_release(self):
        self.send('1 caja de Cristal clásica 470')
        before = self.cart()
        broken = dict(query='aceite cual',refs=[],quantity=2,unit='box')
        duplicate = dict(query='aceite',refs=[],quantity=None,unit=None,narrow=True)
        state = dict(verified=False,stage='select',pos=1,cart=before+[broken,duplicate])
        result = checkout.batch(self.catalog,flow.P,[FOLLOW_UP],state)
        self.assertIn('Smartprice',result.body)
        self.assertEqual(result.options['cart'][:-1],before)
        refreshed = result.options['cart'][-1]
        self.assertEqual((refreshed['query'],refreshed['quantity'],refreshed['unit']),('aceite',2,'box'))
        state['cart'][-1] = dict(duplicate,quantity=1,unit='box')
        result = checkout.batch(self.catalog,flow.P,[FOLLOW_UP],state)
        self.assertEqual([line['quantity'] for line in result.options['cart']],[1,2,1])

    def test_price_question_and_natural_pick_still_require_a_current_offer(self):
        self.send(REQUEST)
        self.send('dame esa')
        self.assertFalse(self.cart()[0]['refs'])
        self.assertIn('Smartprice',self.send('¿Cuál es el más económico?'))
        self.oil['price'] = '2140'
        self.assertIn('Cambió el precio',self.send('ya dame ese'))
        self.assertFalse(self.cart()[0]['refs'])
        self.assertIn('$2.140',self.send('¿tienes marca Smartprice?'))
        self.send('dame esa')
        self.assertEqual(self.amounts(),[(self.oil['id'],2,'box')])

    def test_follow_up_by_brand_is_scoped_to_quantity_and_last_menu(self):
        self.send(REQUEST)
        narrowed = self.send('¿Tienes dos cajas de Bonanza?')
        self.assertNotIn('Smartprice',narrowed)
        self.assertIn('1. Aceite Bonanza',narrowed)
        self.send('1')
        self.assertEqual(self.amounts(),[(301,2,'box')])
        self.send('¿Tienes dos cajas de aceite Bonanza?')
        self.assertEqual(self.amounts(),[(301,2,'box')])
        self.assertIn('Total con impuestos $53.040',self.send('total'))

    def test_question_about_another_family_cannot_pick_the_previous_oil_by_number(self):
        self.send(REQUEST)
        before = self.cart()
        self.assertIn('Cristal',self.send('¿Qué Cristal tienes?'))
        self.send('1')
        self.assertEqual(self.cart(),before)
        self.assert_oil_menu(self.send(FOLLOW_UP))

    def test_short_catalog_shows_prices_before_choosing_an_option(self):
        result = self.send('quiero dos cajas de Cristal 470, ¿cuáles hay?')
        self.assertIn('Ultra',result)
        self.assertIn('por caja de 24 unidades',result)
        self.assertIn('1 caja de Cristal',self.send('¿tienes una caja de Cristal 470?'))
        self.send('la normal')
        self.assertEqual(self.amounts(),[(1,1,'box')])

    def test_separate_quantity_is_not_an_option_or_an_additional_product(self):
        self.send('¿Qué aceites tienen?')
        self.assert_oil_menu(self.send('2 cajas'))
        self.assertIn('3 cajas de Aceite',self.send('3 cajas'))
        self.send('el Bonanza nomás')
        self.assertEqual(self.amounts(),[(301,3,'box')])

    def test_ordinary_orders_and_other_intents_are_not_one_catalog_question(self):
        for message in ('no quiero 2 cajas de aceite de cuál tienes?',
                        'quiero 2 cajas de aceite y 3 de Cristal de cuál tienes?',
                        '1,5 cajas de aceite, ¿qué marcas hay?', '¿tienes despacho a Melinka?',
                        'quiero 2 cajas de aceite', 'qué me recomiendas de mi última compra?',
                        'quita 2 cajas de aceite, ¿qué marcas tienes?'):
            with self.subTest(message=message):
                self.assertIsNone(product_options.inquiry(message))
