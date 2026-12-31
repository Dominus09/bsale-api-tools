"""Real WhatsApp checkout and SQLite state, with a synthetic 91-SKU catalog."""
from unittest import TestCase
from unittest.mock import patch

import service
if __package__:
    from . import test_checkout as fixture
else:
    import test_checkout as fixture


def products(start,end,numbered=False):
    return '\n'.join((f'{idx}. ' if numbered else '')+f'1 caja de Jugo Prueba {300+i} cc'
                     for idx,i in enumerate(range(start,end+1),1))


class LargeCartTests(TestCase):
    send = fixture.CheckoutTests.send
    view = fixture.CheckoutTests.view

    def setUp(self):
        fixture.CheckoutTests.setUp(self)
        self.post = self.enterContext(patch.object(service.luna.httpx,'post'))
        self.items[:] = [dict(self.items[0],id=i,name=f'JUGO PRUEBA {300+i} CC (SEC 6)',
                              barcode=f'test-{i}',price='1000',sec=6,step=6,type='Jugo')
                         for i in range(1,92)]
        self.send(fixture.RUT)

    def tearDown(self):
        self.model.assert_not_called()
        self.post.assert_not_called()
        self.assertEqual(self.chat.usage()['calls'],0)
        self.assertTrue(all(call.kwargs=={'fresh':True} for call in self.catalog.load.call_args_list))
        self.assertTrue(all(len(call.args[1])<=2000 for call in self.gateway.send.call_args_list))

    def preview(self,text):
        result = self.send(text)
        self.assertNotIn('Subtotal',result)
        self.assertNotIn('Total con impuestos',result)
        return result

    def test_numbered_twelve_items_edit_and_combine_pages_at_confirmation(self):
        self.assertIn('12 productos',self.preview(products(1,12,numbered=True)))
        first = self.preview('detalle 1')
        second = self.preview('detalle 2')
        self.assertIn('Página 1 de 2',first)
        self.assertIn('Página 2 de 2',second)
        for i in range(1,13):
            label = f'{i}. Jugo Prueba {300+i} cc'
            self.assertIn(label,first if i<=6 else second)
            self.assertNotIn(label,second if i<=6 else first)
        self.assertIn('3 cajas',self.preview('producto 10: 3 cajas'))
        self.assertEqual(self.view()['checkout']['count'],12)
        self.assertIn('¿Quieres',self.preview('listo'))
        total = self.send('sí dale')
        self.assertEqual(total.count('Subtotal'),6)
        self.assertIn('Total con impuestos $84.000',total)
        page = self.send('detalle 2')
        self.assertIn('Total con impuestos $84.000',page)
        self.assertEqual(page.count('Subtotal'),6)
        self.assertEqual(page.count('Subtotal $18.000'),1)
        self.preview('quitar 10')
        self.assertEqual(self.view()['checkout']['count'],11)
        self.assertIn('Total con impuestos $66.000',self.send('total'))

    def test_bad_middle_line_or_excess_never_appends_a_partial_batch(self):
        self.preview(products(1,12))
        previous = self.chat._session(fixture.P)['cart']
        for invalid in (products(13,24).replace('1 caja de Jugo Prueba 318 cc','Jugo Prueba'),
                        products(13,91), products(1,91)):
            self.preview(invalid)
            self.assertEqual(self.chat._session(fixture.P)['cart'],previous)

    def test_single_ninety_line_message_stays_intact_and_limit_is_atomic(self):
        self.assertIn('90 productos',self.preview(products(1,90)))
        self.assertIn('90. Jugo Prueba 390 cc',self.preview('detalle 15'))
        self.assertIn('90',self.preview(products(91,91)))
        self.assertEqual(self.view()['checkout']['count'],90)
        self.preview('listo')
        total = self.send('si dale')
        self.assertIn('Total con impuestos $540.000',total)
        self.assertIn('90 productos',total)
        self.assertIn('Total con impuestos $540.000',self.send('detalle 15'))

    def test_three_batches_accumulate_without_losing_or_repeating_variants(self):
        for end in (30,60,90):
            self.preview(products(end-29,end))
            self.assertEqual(self.view()['checkout']['count'],end)
        cart = self.chat._session(fixture.P)['cart']
        self.assertEqual([line['refs'][0][0] for line in cart],list(range(1,91)))
        self.assertIn('Total con impuestos $540.000',self.send('total'))

    def test_stock_lost_off_screen_blocks_final_amount(self):
        self.preview(products(1,12))
        self.preview('detalle 1')
        self.preview('listo')
        self.items[9]['stock'] = 5
        blocked = self.preview('sí')
        self.assertIn('producto 10',blocked)
        self.assertIn('stock suficiente',blocked)
        self.assertEqual(self.view()['checkout']['stage'],'review')
        self.preview('total')

    def test_price_changed_off_screen_requires_fresh_confirmation(self):
        self.preview(products(1,12))
        self.preview('detalle 2')
        self.preview('listo')
        self.items[0]['price'] = '1200'
        changed = self.preview('si dale')
        self.assertIn('actualizaron',changed)
        self.assertIn('$1.200 por unidad',changed)
        self.assertIn('Página 1 de 2',changed)
        self.assertEqual(self.view()['checkout']['stage'],'confirm')
        self.assertIn('Total con impuestos $73.200',self.send('sí dale'))

    def test_greeting_and_page_navigation_between_offer_and_acceptance(self):
        self.assertIn('12 productos',self.preview('Hola!\nMi pedido:\n'+products(1,12)+'\nGracias!'))
        self.assertIn('¿Quieres',self.preview('listo'))
        self.assertIn('¿Quieres',self.preview('detalle 1'))
        self.assertIn('Total con impuestos $72.000',self.send('sí dale'))
