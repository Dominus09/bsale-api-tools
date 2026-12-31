"""Run the whole WhatsApp exchange with synthetic fixtures, no remote calls."""
from unittest import TestCase

import luna
import sales

if __package__:
    from . import test_mixed_orders as flow
else:
    import test_mixed_orders as flow

P, RUT = flow.flow.P, flow.flow.RUT
FORMAT = 'la normal y los packs de 350'
UPDATE = '2 cajas de aceite y 10 pack de crsital'


class LunaDialogue(TestCase):
    send = flow.MixedOrders.send
    cart = flow.MixedOrders.cart
    view = flow.MixedOrders.view
    tearDown = flow.MixedOrders.tearDown  # also checks model calls and metering

    def setUp(self):
        flow.MixedOrders.setUp(self)
        for i,brand in enumerate(('BONANZA MARAVILLA','MIRAFLORES MARAVILLA'),1):
            self.items.append(dict(self.oil,name=f'ACEITE {brand} 900 CC (SEC 12)',
                                   id=300+i,barcode=f'new-{i}'))

    def queue(self):
        return sales.orders(self.db,self.chat.contacts)

    def amounts(self):
        return [(r['refs'][0][0],r['quantity'],r['unit']) for r in self.cart()]

    def ask_oil(self):
        menu = self.send('necesito cotizar aceite')
        self.assertIn('Smartprice 900 cc',menu)
        self.assertIn('por caja de 12 unidades',menu)
        self.assertIn('Bonanza',menu)
        self.assertIn('Miraflores',menu)

    def proposal(self):
        self.ask_oil()
        first = self.send(flow.SPOKEN)
        for answer in ('Smartprice','10 cajas','Normal o Ultra','350 o 470','2 packs de 12'):
            self.assertIn(answer,first)
        self.assertIn('4 packs (2 cajas) o 6 packs (3 cajas)',self.send(FORMAT))
        original = self.cart()
        proposal = self.send(UPDATE)
        self.assertIn('2 cajas de Aceite Smartprice',proposal)
        self.assertIn('Mantener 10 cajas de Cristal lata 470',proposal)
        self.assertIn('10 packs de Cristal',proposal)
        self.assertNotIn('crsital',proposal.lower())
        self.assertEqual(original,self.cart())
        return original

    def test_replay_to_local_sales_review_only_after_total(self):
        self.assertIn('RUT',self.send('cambiar rut'))
        self.send(RUT)
        self.send('historial')
        self.assertNotIn('Opciones para reponer',self.send('que productos he dejado de comprar?'))
        self.proposal()
        quote = self.send('1')
        self.assertEqual(self.amounts(),[(self.oil['id'],2,'box'),(1,10,'box'),(4,10,'pack')])
        for phrase in ('2 cajas de 12 unidades','10 cajas de 24 unidades','10 packs (5 cajas)'):
            self.assertIn(phrase,quote)
        self.assertNotIn('Subtotal',quote)
        self.assertIn('¿Quieres',self.send('listo'))
        total = self.send('si dale')
        self.assertIn('Total con impuestos $274.000',total)
        self.assertEqual(total.count('Subtotal'),3)
        self.assertEqual(self.queue(),[])
        self.assertIn('por confirmar',self.send('confirmo el pedido'))
        order, = self.queue()
        self.assertEqual((order['total'],len(order['lines']),order['status']),(274000,3,'pending'))

    def test_no_unseen_approval_duplicate_or_wrong_item(self):
        self.ask_oil()
        self.send(flow.SPOKEN,FORMAT)
        self.assertEqual(self.amounts(),[(self.oil['id'],5,'box'),(1,10,'box'),(4,5,'pack')])
        self.send(UPDATE,'sí')
        self.assertEqual(self.cart()[0]['quantity'],5)
        self.send('confirmo el pedido')
        self.assertEqual(self.queue(),[])
        self.send('2')
        self.assertEqual(self.cart()[0]['quantity'],5)
        self.assertIn('6 packs (3 cajas)',self.send('dale seis packs'))
        self.assertNotIn('Total con impuestos',self.send(FORMAT))
        self.assertEqual(len(self.cart()),3)

    def test_orphan_formats_are_not_products_or_quantities(self):
        self.send(FORMAT)
        self.assertEqual(self.cart(),[])
        self.ask_oil()
        before = self.cart()
        for turn in (FORMAT,'la normal','los packs de 350'):
            self.send(turn)
            self.assertEqual(self.cart(),before)
        menu = self.send(UPDATE)
        self.assertIn('1. Aceite Smartprice',menu)
        self.assertIn('10 packs de Cristal',self.send('1'))
        self.assertEqual(len(self.cart()),2)
        self.send('x12 lata 350')
        self.assertEqual(self.amounts(),[(self.oil['id'],2,'box'),(4,10,'pack')])

    def test_clear_rejection_and_only_two_requested(self):
        old = self.proposal()
        self.send('no')
        self.assertEqual(old,self.cart())
        self.send('mejor '+UPDATE)
        self.send('solo esos dos')
        self.assertEqual(self.amounts(),[(self.oil['id'],2,'box'),(4,10,'pack')])
        self.assertEqual(self.queue(),[])

    def test_add_and_set_are_distinct_and_repriced(self):
        self.ask_oil()
        self.send(flow.SPOKEN)
        self.send('la normal','los packs de 350')
        self.send('mejor 10 packs de cristal')
        self.assertEqual([r['quantity'] for r in self.cart()],[5,10,10])
        self.assertIn('7 cajas',self.send('súmame '+UPDATE))
        self.oil.update(price='1300')
        self.assertIn('$1.300 por unidad',self.send('sí dale'))
        self.assertEqual([r['quantity'] for r in self.cart()],[7,10,20])
        self.send('2 cajas de aceite')
        self.send('sí')
        self.assertEqual([r['quantity'] for r in self.cart()],[2,10,20])

    def test_failed_revalidation_does_not_pick_another_sku_or_close(self):
        old = self.proposal()
        self.items.remove(self.oil)
        self.assertIn('Cambió',self.send('1'))
        self.assertEqual(old,self.cart())
        self.assertEqual(self.queue(),[])

    def test_version_is_local_while_awaiting_a_reply_or_rut(self):
        self.send('cambiar rut')
        self.catalog.reset_mock()
        self.assertIn(luna.RELEASE,self.send('versión'))
        self.catalog.load.assert_not_called()
        self.catalog.history.assert_not_called()
        self.catalog.customer.assert_not_called()
        self.send(RUT)
        self.proposal()
        old = self.chat._session(P)
        self.assertIn(luna.RELEASE,self.send('version luna'))
        self.assertEqual(old,self.chat._session(P))
        self.send('1')
        self.assertEqual([r['quantity'] for r in self.cart()],[2,10,10])
