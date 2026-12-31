"""Conversational guidance uses the existing synthetic chat and no model calls."""
from unittest import TestCase

import customer_care
import sales
import service

if __package__:
    from . import test_customer_care as care, test_luna_dialogue as dialogue
else:
    import test_customer_care as care, test_luna_dialogue as dialogue


class GuidanceTests(TestCase):
    setUp = care.CareTests.setUp
    tearDown = care.CareTests.tearDown
    send = care.CareTests.send
    cart = care.CareTests.cart
    view = care.CareTests.view

    def test_help_before_identification_keeps_request_but_never_shows_personal_data(self):
        self.send('1 caja de Vital sin gas 600')
        answer = self.send('Luna me perdí')
        self.assertIn('RUT',answer)
        self.assertNotIn('Vital',answer)
        self.catalog.customer.assert_not_called()
        self.catalog.history.assert_not_called()
        self.assertIn('Vital S/Gas',self.send(care.RUT))

    def test_pending_options_are_explained_without_reordering_or_repricing(self):
        self.send(care.RUT)
        self.send('2 cajas de Vital 600')
        before = self.chat._session(care.P)
        self.catalog.reset_mock()
        for text in ('no te entendí', 'oye, no caché po', '¿en qué íbamos?', 'cómo sigo?'):
            response = self.send(text)
            self.assertIn('producto 1',response)
            self.assertIn('2 cajas',response)
            self.assertIn('S/Gas',response)
            self.assertIn('C/Gas',response)
            self.assertNotIn('$',response)
            self.assertEqual(before,self.chat._session(care.P))
        self.catalog.load.assert_not_called()
        self.assertIn('C/Gas',self.send('la con gas'))
        self.assertEqual(self.cart()[0]['refs'][0][0],122)

    def test_quantity_prompt_then_polite_pause_and_resume_does_not_accept_an_order(self):
        self.send(care.RUT)
        self.send('cotizar Vital sin gas 600')
        self.assertIn('Cuántas cajas',self.send('¿cómo seguimos?'))
        self.send('2 cajas')
        self.assertIn('qué llevo',self.send('cómo retomo la cotización'))
        self.send('listo')
        self.assertIn('total con impuestos',self.send('me enredé'))
        self.assertIn('Total con impuestos $24.000',self.send('dale'))
        for text in ('bacán, mil gracias', 'vale, chao', 'gracias Luna', 'después te escribo'):
            self.assertNotIn('pedido confirmado',self.send(text))
            self.assertEqual(self.view()['mode'],service.AUTO)
            self.assertEqual(self.view()['checkout']['stage'],'total')
        self.assertIn('ventas lo revise',self.send('en qué quedamos?'))
        self.assertEqual(len(self.cart()),1)

    def test_explicit_request_for_staff_does_not_create_an_order(self):
        self.send(care.RUT)
        self.send('1 caja de Vital sin gas 600')
        self.send('total')
        self.assertIn('pendiente',self.send('Luna, me pasai con alguien de ventas porfi?'))
        self.assertEqual(self.view()['mode'],service.MANUAL)
        self.assertEqual(self.view()['checkout']['count'],1)
        self.assertEqual(sales.orders(self.db,self.chat.contacts),[])

    def test_colloquial_staff_request_must_be_explicit(self):
        for text in ('oye me puedes derivar con un vendedor porfa','comunicame con una persona real',
                     'quiero que me atienda una persona','me pasas con ventas xfa'):
            self.assertTrue(customer_care.handoff(text),text)
        for text in ('no me pasai con ventas','quiero una oferta de ventas','no gracias',
                     'si hay descuento pasame con ventas','no quiero hablar con un vendedor'):
            self.assertFalse(customer_care.handoff(text),text)

    def test_model_hint_contains_only_stage_and_cannot_promise_a_cart_edit(self):
        state = dict(stage='review',cart=['test-item'],profile='test-profile',
                     pack_choice=dict(values=[4,6],price='5850'))
        hint = customer_care.context('base',state,300)
        self.assertIn('packs',hint)
        for field in ('test-item','test-profile','5850'):
            self.assertNotIn(field,hint)
        self.assertEqual(customer_care.context('base',state,20),'base')
        for claim in ('Ya te lo agregué','Actualicé tu lista','Lo anoté para el viernes'):
            self.assertIn('vendedor',customer_care.checked_reply(claim))


class PackGuidanceTests(TestCase):
    setUp = dialogue.LunaDialogue.setUp
    tearDown = dialogue.LunaDialogue.tearDown
    send = dialogue.LunaDialogue.send
    cart = dialogue.LunaDialogue.cart
    view = dialogue.LunaDialogue.view

    def test_whatsapp_flow_keeps_visible_brands_then_pack_choice_through_interruptions(self):
        self.send('necesito cotizar aceite')
        guide = self.send('me perdí')
        for brand in ('Smartprice','Bonanza','Miraflores'):
            self.assertIn(brand,guide)
        self.send(dialogue.flow.SPOKEN)
        self.send(dialogue.FORMAT)
        before = self.chat._session(dialogue.P)
        self.assertIn('jueves o viernes',self.send('¿y cuándo van pa Melinka?'))
        self.assertIn('!prueba vendedor',self.send('me hacen precio?'))
        guide = self.send('no te entendí Luna')
        for part in ('5 packs','4 packs o 6 packs','350','caja de 2 packs de 12 unidades'):
            self.assertIn(part,guide)
        self.assertIn('4 packs o 6 packs',self.send('¿Por qué no puedo pedir 5 packs?'))
        self.assertEqual(before,self.chat._session(dialogue.P))
        self.assertIn('6 packs (3 cajas)',self.send('6 packs porfa'))
        self.assertEqual([row['quantity'] for row in self.cart()],[5,10,6])
