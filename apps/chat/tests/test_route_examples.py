"""Replay sales conversations using synthetic SKUs, prices, inventory and GOWA."""
from unittest import TestCase

if __package__:
    from . import test_order_sequence as flow
else:
    import test_order_sequence as flow


class RouteExamples(TestCase):
    send = flow.OrderedQuoteTests.send
    view = flow.OrderedQuoteTests.view
    cart = flow.OrderedQuoteTests.cart
    tearDown = flow.OrderedQuoteTests.tearDown  # No model call, no token cost.

    def setUp(self):
        flow.OrderedQuoteTests.setUp(self)
        for sku,name,sec in (
            (101,'HARINA MARIPOSA 25 KG',1),
            (102,'HARINA MARIPOSA 1 KG',25),
            (103,'HARINA MARIPOSA 25 GR',1),
            (104,'HARINA OTRA 25 KG',1),
            (105,'HARINA MARIPOSA 25 KG + REGALO',1),
            (111,'COCA COLA DESECHABLE 1.5 LT',6),
            (112,'COCA COLA* ZERO DESECHABLE 1.5 LT',6),
            (113,'COCA COLA DESECHABLE 2 LT',6),
            (114,'COCA COLA DESECHABLE 500 CC',12),
            (121,'VITAL S/GAS DESECHABLE 600 CC',12),
            (122,'VITAL C/GAS DESECHABLE 600 CC',12),
            (123,'VITAL S/GAS DESECHABLE 1.6 LT',6),
        ):
            self.items.append(dict(self.items[0],id=sku,type='Ejemplo',barcode=f'test-id-{sku}',
                                   name=f'{name} (SEC {sec})',sec=sec,step=sec))

    def assert_lines(self,*expected):
        rows = self.cart()
        self.assertTrue(all(len(row['refs'])==1 for row in rows),rows)
        self.assertEqual([(r['refs'][0][0],r['quantity'],r['unit']) for r in rows],list(expected))

    def test_explicit_sacks_before_identification_never_bill_the_weight(self):
        self.assertIn('RUT',self.send('2 sacos de harina mariposa 25 kilos'))
        self.catalog.load.assert_not_called()
        preview = self.send(flow.RUT)
        self.assert_lines((101,2,'unit'))
        self.assertIn('2 unidades',preview)
        self.assertNotIn('Subtotal',preview)
        self.assertIn('Total con impuestos $2.000',self.send('total'))

    def test_decimal_spoken_and_written_litres_preserve_the_same_variant(self):
        for volume in ('litro y medio','un litro y medio','1 litro y medio','1,5 L','1.5 lt','1500 ml'):
            with self.subTest(volume=volume):
                self.send(flow.RUT)
                preview = self.send('2 cajas de Coca Cola normal de '+volume)
                self.assert_lines((111,2,'box'))
                self.assertNotIn('Zero',preview)
                self.assertIn('12 unidades',preview)
                self.assertNotIn('Subtotal',preview)
                self.assertIn('Total con impuestos $12.000',self.send('total'))

    def test_water_variants_are_distinct_even_on_one_line(self):
        for greeting in ('','Hola, me anotas '):
            with self.subTest(greeting=greeting):
                self.send(flow.RUT)
                self.send(greeting+'1 caja de Vital sin gas 600 y 2 cajas de Vital con gas 600')
                self.assert_lines((121,1,'box'),(122,2,'box'))
                final = self.send('total')
                self.assertEqual(final.count('Subtotal'),2)
                self.assertIn('Total con impuestos $36.000',final)

    def test_mixed_order_keeps_sacks_and_both_soft_drink_variants(self):
        self.send(flow.RUT)
        preview = self.send('2 sacos de harina Mariposa de 25 kilos, '
                            '1 caja de Coca Cola sin azúcar 1,5 L y '
                            '2 cajas de Coca Cola normal de litro y medio')
        self.assert_lines((101,2,'unit'),(112,1,'box'),(111,2,'box'))
        self.assertNotIn('Subtotal',preview)
        self.assertIn('Total con impuestos $20.000',self.send('total'))

    def test_volume_alone_does_not_choose_sugar_or_gas(self):
        for order in ('1 caja de Coca Cola de 1,5 L','1 caja de Vital 600 cc'):
            with self.subTest(order=order):
                self.send(flow.RUT)
                reply = self.send(order)
                self.assertNotIn('Subtotal',reply)
                self.assertEqual(len(self.cart()[0]['refs']),2)
                self.assertTrue(self.view()['checkout']['lines'][0]['pending'])
                self.assertNotIn('Total con impuestos',self.send('total'))

    def test_colloquial_case_order_keeps_variants_pending(self):
        self.send(flow.RUT)
        self.send('wena, me das 2 cajitas de cristal 470 y una de escudo 470 porfa')
        self.assertEqual([r['quantity'] for r in self.cart()],[2,1])
        self.assertEqual([r['unit'] for r in self.cart()],['box','box'])
        self.assertTrue(all(line['pending'] for line in self.view()['checkout']['lines']))
        self.send('la normal')
        preview = self.send('la normal')
        self.assert_lines((1,2,'box'),(16,1,'box'))
        self.assertNotIn('Subtotal',preview)
        self.assertNotIn('Total con impuestos',self.send('listo'))
        self.assertIn('Total con impuestos $72.000',self.send('sí dale'))

    def test_negatives_and_ambiguous_measures_cannot_mutate_cart(self):
        self.send(flow.RUT)
        self.send('1 caja de Vital sin gas 600')
        self.assert_lines((121,1,'box'))
        for text in ('no quiero 2 sacos de harina Mariposa 25 kilos',
                     'dos sacos de harina Mariposa', '1,5 sacos de harina Mariposa 25 kg',
                     '25 kilos de harina Mariposa','2 sacos de harina Mariposa de 1,5 kg',
                     '1,5 cajas de Coca Cola normal de 1,5 L',
                     '2 cajitas de cristal 470 y -2 cajitas de escudo 470'):
            with self.subTest(message=text):
                reply = self.send(text)
                self.assertNotIn('Subtotal',reply)
                self.assert_lines((121,1,'box'))

    def test_case_count_is_never_a_sack_weight(self):
        self.items[:] = [r for r in self.items if r['id']!=101]
        self.send(flow.RUT)
        response = self.send('dos sacos de harina Mariposa de 25 kg')
        self.assertNotIn('$',response)
        self.assertFalse(any(r['refs'] for r in self.cart()))
        self.assertNotIn('Total con impuestos',self.send('total'))
