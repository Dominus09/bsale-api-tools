"""Private pilot. Synthetic invoices, contacts, transport and product catalog."""
from contextlib import nullcontext
from unittest import TestCase
from unittest.mock import patch

import httpx

import catalog
import sales
from gowa import GowaError
from service import Conflict

if __package__:
    from . import test_customer_care as care
else:
    import test_customer_care as care

P,RUT = care.P,care.RUT


class SalesFlow(TestCase):
    setUp = care.CareTests.setUp
    tearDown = care.CareTests.tearDown
    send = care.CareTests.send
    cart = care.CareTests.cart
    view = care.CareTests.view

    def total(self):
        self.send(RUT)
        self.send('1 caja de Vital sin gas 600')
        self.assertIn('confirmo el pedido',self.send('total'))

    def queue(self):
        return sales.orders(self.db,self.chat.contacts)

    def test_recommendation_does_not_just_replay_the_welcome_menu(self):
        self.catalog.customer.return_value['variants'].append(112)
        first = self.send(RUT)
        self.assertNotIn('Zero',first)
        body = self.send('alguna reposición que me recomiendes ?')
        self.assertIn('Zero',body)
        self.assertIn('2 fechas distintas',body)
        self.assertIn('última factura',body)
        self.assertNotIn('Compras facturadas',body)
        self.assertNotIn('para revisar tus faltantes',body.casefold())
        self.send('2 cajas de la opción 1')
        self.assertEqual(self.cart()[0]['refs'][0][0],112)
        self.assertEqual(self.cart()[0]['quantity'],2)
        self.assertNotIn('Zero',self.send('¿qué me conviene volver a pedir?'))

    def test_alias_requires_its_own_confirmation_and_a_current_price(self):
        sales.add_alias(self.db,self.catalog,'blanquita',121)
        self.send(RUT)
        self.assertIn('Vital S/Gas',self.send('dame 2 cajas de blanquita'))
        self.assertEqual(self.cart(),[])
        self.assertIn('mantuve',self.send('no').casefold())
        self.assertEqual(self.cart(),[])
        self.send('2 cajas de blanquita')
        self.by_id[121]['price']='1500'
        self.assertIn('Cambió',self.send('sí'))
        self.assertEqual(self.cart(),[])
        self.send('dos cajas de blanquita')
        self.assertIn('$1.500',self.send('sí dale'))
        self.assertEqual(len(self.cart()),1)
        self.assertEqual((self.cart()[0]['quantity'],self.cart()[0]['refs'][0][0]),(2,121))

    def test_alias_revocation_and_unrelated_follow_up(self):
        sales.add_alias(self.db,self.catalog,'blanquita',121)
        self.send(RUT)
        self.send('1 caja de blanquita')
        sales.remove_alias(self.db,sales.aliases(self.db)[0]['id'])
        self.assertIn('Cambió',self.send('sí dale'))
        self.assertFalse(self.cart())
        sales.add_alias(self.db,self.catalog,'blanquita',121)
        self.send('1 caja de blanquita')
        self.send('1 caja de Vital con gas 600')
        self.assertNotIn('alias_prompt',self.chat._session(P))
        self.assertEqual([line['refs'][0][0] for line in self.cart()],[122])

    def test_order_needs_explicit_decision_and_merchant_review(self):
        self.total()
        self.assertEqual(self.queue(),[])
        self.assertIn('por confirmar',self.send('confirmo el pedido'))
        self.assertEqual(self.view()['mode'],'manual')
        order, = self.queue()
        self.assertEqual((order['status'],order['total']),('pending',12000))
        self.assertEqual(order['lines'][0]['units'],12)
        self.assertNotIn(P,str(order))
        self.assertNotIn(RUT,str(order))
        self.assertEqual(sales.orders(self.db,{}),[])
        self.by_id[121]['stock']=0
        with self.assertRaises(sales.ReviewError):
            sales.decide(self.db,self.chat.contacts,self.catalog,order['id'],'approve')
        self.assertEqual(self.queue()[0]['status'],'pending')
        self.by_id[121]['stock']=12
        sales.decide(self.db,self.chat.contacts,self.catalog,order['id'],'approve')
        self.assertEqual(self.queue()[0]['status'],'approved')
        with self.assertRaises(sales.ReviewError):
            sales.decide(self.db,self.chat.contacts,self.catalog,order['id'],'reject')

    def test_declining_or_asking_about_confirmation_never_creates_an_order(self):
        self.total()
        self.send('gracias','¿confirmo el pedido?')
        self.assertEqual(self.queue(),[])

    def test_incomplete_cart_cannot_create_an_order(self):
        self.send(RUT)
        self.send('2 cajas de cristal 470')
        self.send('confirmo el pedido')
        self.assertEqual(self.queue(),[])

    def test_changed_price_means_sales_review_but_no_order(self):
        self.total()
        self.by_id[121]['price']='1200'
        self.assertIn('precio',self.send('confirmo mi pedido'))
        self.assertEqual(self.queue(),[])

    def test_failed_delivery_does_not_commit_customer_intent(self):
        self.total()
        self.gateway.send.side_effect=GowaError('fallo de prueba')
        with self.assertRaises(Conflict):
            self.send('confirmo el pedido')
        self.assertEqual(self.queue(),[])

    def test_volume_hint_contains_no_client_data_and_never_changes_the_total(self):
        self.send(RUT)
        self.send('3 cajas de Vital sin gas 600')
        self.catalog.volume.return_value = dict(available=True,boxes=3,rate=0,missing=2,next_rate=1)
        msg = self.send('¿algún descuento por volumen?')
        self.assertIn('faltan 2 cajas',msg)
        self.assertIn('1%',msg)
        self.catalog.volume.assert_called_once_with([dict(variant=121,sec=12,units=36)])
        self.assertIn('Total con impuestos $36.000',self.send('total'))
        self.assertEqual(self.queue(),[])

    def test_invalid_or_missing_tier_does_not_generate_an_offer(self):
        self.total()
        for response in [None,{'available':False},dict(available=True,rate=9,boxes=1,missing=None,next_rate=None),
                         dict(available=True,rate=7,boxes=2,missing=2,next_rate=8)]:
            self.catalog.volume.return_value=response
            msg=self.send('algún descuento?')
            self.assertIn('vendedor',msg)
            self.assertNotIn('%',msg)
        self.assertEqual(len(self.cart()),1)


class SalesTransport(TestCase):
    def test_fixed_paths_and_limited_payload(self):
        client = catalog.Catalog('x'*32,pilot_phone=P)
        with patch.object(httpx,'stream') as stream:
            stream.return_value = nullcontext(httpx.Response(200,json={'clients':[]}))
            self.assertEqual(client.opportunities(),{'clients':[]})
            self.assertEqual(stream.call_args.args,('GET',catalog.OPPORTUNITIES_URL))
            self.assertIsNone(stream.call_args.kwargs['json'])
            self.assertFalse(stream.call_args.kwargs['follow_redirects'])
            rows = [dict(variant=3,sec=6,units=12)]
            stream.return_value = nullcontext(httpx.Response(404))
            self.assertEqual(client.volume(rows),{'available':False})
            self.assertEqual(stream.call_args.args,('POST',catalog.VOLUME_URL))
            self.assertEqual(stream.call_args.kwargs['json'],{'lines':rows})
            self.assertNotIn('X-Quillotana-Pilot',stream.call_args.kwargs['headers'])
