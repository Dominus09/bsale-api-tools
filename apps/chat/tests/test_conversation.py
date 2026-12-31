"""Offline replay of natural WhatsApp messages with a synthetic customer and ERP."""
import json
from unittest import TestCase
from unittest.mock import patch

import httpx

import checkout
import conversation
import luna
import service
if __package__:
    from . import test_checkout as fixture
    from .test_luna import completed
else:
    import test_checkout as fixture
    from test_luna import completed

P, OTHER, RUT = fixture.P, fixture.OTHER, fixture.RUT
HISTORY = 'que puedes recomendarme de mi pedido anterior?'
FIRST = 'necesito cristal de 470 y cristal pack x12'
SECOND = '10 cajas cristal 470 y 10 packs de cristal x 12 lata 350'
MORE = 'la normal nomás y agrégame 5 cajas de escudo'


def output(*rows,choice=''):
    result = completed()
    result['output'][-1]['content'][0]['text'] = json.dumps(dict(eleccion=choice,productos=[
        dict(producto=q,cantidad=n,unidad=u) for q,n,u in rows]))
    return httpx.Response(200,json=result)


FIRST_RESULT = output(('cristal 470',None,None),('cristal pack x12',None,'pack'))
SECOND_RESULT = output(('cristal 470',10,'box'),('cristal pack x12 lata 350',10,'pack'))
MORE_RESULT = output(('escudo',5,'box'),choice='la normal nomás')


class WhatsAppV3(TestCase):
    send = fixture.CheckoutTests.send
    view = fixture.CheckoutTests.view

    def setUp(self):
        fixture.CheckoutTests.setUp(self)
        self.post = self.enterContext(patch.object(luna.httpx,'post'))
        self.post.return_value = httpx.Response(503)
        self.items.extend([
            dict(self.items[0],id=4,name='CRISTAL PACK LATA 350 CC X 12 UNID (SEC 2)',
                 sec=2,step=2,price='7200',stock=10,barcode='p4'),
            dict(self.items[0],id=5,name='ESCUDO LAGER LATA 470 CC (SEC 24)',barcode='p5'),
            dict(self.items[0],id=6,name='CRISTAL PACK LATA 350 CC X 6 UNID (SEC 4)',
                 sec=4,step=4,price='3999',barcode='p6')])

    def test_replay_through_real_service_with_structured_responses(self):
        self.post.side_effect = [FIRST_RESULT,SECOND_RESULT,MORE_RESULT]
        self.assertIn('RUT',self.send('Hola'))
        self.assertIn('Melinka',self.send(RUT))
        self.assertIn('confirme este WhatsApp',self.send(HISTORY))
        self.post.assert_not_called()
        self.assertIn('Cuántas cajas',self.send(FIRST))
        self.assertEqual(self.view()['checkout']['count'],2)
        result = self.send(SECOND)
        self.assertIn('10 cajas de Cristal 470',result)
        self.assertIn('10 packs de Cristal lata 350 cc x12 (5 cajas de 2 packs de 12 unidades)',result)
        self.assertIn('2. Cristal Ultra',result)
        self.assertNotIn('$',result)
        lines = self.view()['checkout']['lines']
        self.assertEqual([l['amount'] for l in lines],['10 cajas','10 packs'])
        self.assertEqual([l['pending'] for l in lines],[True,False])
        self.assertIn('Producto 3 de 3',self.send(MORE))
        self.assertEqual(self.view()['checkout']['count'],3)
        preview = self.send('la silver')
        for text in ('$701 por unidad','10 cajas de 24 unidades','$7.200 por pack','10 packs (5 cajas)',
                     '5 cajas de 24 unidades','Escudo Silver'):
            self.assertIn(text,preview)
        self.assertNotIn('Subtotal',preview)
        self.assertNotIn('Ultra',preview)
        self.assertIn('¿Quieres',self.send('listo'))
        final = self.send('sí')
        self.assertIn('Total con impuestos $324.600',final)
        self.assertEqual(final.count('Subtotal'),3)
        self.assertEqual(self.post.call_count,3)
        self.model.assert_not_called()
        usage = self.chat.usage()
        self.assertEqual((usage['calls'],usage['held'],usage['inputs']),(3,0,1050))
        for call in self.post.call_args_list:
            payload = call.kwargs['json']
            self.assertEqual(payload['text']['format']['type'],'json_schema')
            self.assertTrue(payload['text']['format']['strict'])
            self.assertFalse(payload['store'])
            self.assertNotIn('tools',payload)
            self.assertEqual(len(payload['input']),1)
            for private in [RUT,'12345678',P,'$','7200','p4','stock','Escudo Silver',HISTORY]:
                self.assertNotIn(private,str(payload['input']))
        self.assertIn('cristal pack x12',self.post.call_args.kwargs['json']['input'][0]['content'])
        self.assertNotIn('eleccion',str(self.view()))

    def test_demo_repeats_fictitious_suggestions_without_access_or_ai(self):
        self.send('demo')
        answer = self.send(HISTORY)
        self.assertIn('Compras ficticias',answer)
        self.assertIn('1. Cristal',answer)
        self.post.assert_not_called()
        self.send(FIRST)
        self.send('10 cajas y 10 packs')
        self.assertIn('10 packs (5 cajas)',self.send('la normal nomás'))
        self.assertIn('Compras ficticias',self.send('listo'))
        self.assertIn('Total con impuestos $240.240',self.send('sí'))
        self.assertIn('RUT',self.send('salir'))
        self.assertIn('RUT',self.send('total'))
        self.assertEqual(self.post.call_count,1)
        self.catalog.customer.assert_not_called()
        self.model.assert_not_called()

    def test_ai_understands_misspelling_and_does_not_receive_other_customers(self):
        self.post.return_value = output(('cristal clasica 470',4,'box'))
        self.send(RUT)
        result = self.send('ponme 4 cajas de crstal clasica de 470 po')
        self.assertIn('96 unidades',result)
        self.assertNotIn('Ultra',result)
        self.post.assert_called_once()
        self.assertIn('RUT',self.send('total',phone=OTHER))
        self.assertNotIn('Cristal',self.send('sí',phone=OTHER))
        self.assertIn('Total con impuestos $67.296',self.send('total'))
        self.assertEqual(self.chat.usage()['calls'],1)

    def test_error_reserves_cost_and_local_parser_preserves_cart(self):
        self.send(RUT)
        self.post.side_effect = [httpx.ReadTimeout('private'),httpx.Response(429)]
        self.send(FIRST)
        self.send(SECOND)
        preview = self.send('normal')
        self.assertIn('10 packs (5 cajas)',preview)
        self.assertIn('10 cajas de 24',preview)
        self.assertNotIn('private',str(self.view()))
        self.assertEqual(self.chat.usage()['held'],2*luna.RESERVE_USD_MICRO)
        self.assertEqual(self.post.call_count,2)
        self.model.assert_not_called()

    def test_cap_fallback_and_targeted_correction_without_losing_other_products(self):
        self.send(RUT)
        with patch.object(service,'MAX_CALLS',0):
            self.send(FIRST)
            self.send(SECOND)
            self.send('normal')
            result = self.send('mejor que sean 6 packs')
            self.assertIn('6 packs (3 cajas)',result)
            self.assertIn('10 cajas de 24',result)
            self.assertIn('Total con impuestos $211.440',self.send('total'))
        self.assertEqual(self.view()['checkout']['count'],2)
        self.model.assert_not_called()
        self.post.assert_not_called()

    def test_model_never_sets_prices_amounts_choices_or_extra_lines(self):
        self.send(RUT)
        self.post.return_value = output(('cristal ultra 470',999,'box'),('cristal pack x6',20,'pack'))
        self.assertIn('Ultra',self.send(SECOND))
        self.assertEqual(self.view()['checkout']['count'],2)
        preview = self.send('la normal')
        self.assertIn('10 cajas de 24',preview)
        self.assertIn('10 packs (5 cajas)',preview)
        self.assertNotIn('999 cajas',preview)
        self.assertNotIn('x6',preview)
        self.assertNotIn('Subtotal',preview)
        self.items[3]['stock']=8
        result = self.send('total')
        self.assertIn('stock suficiente',result)
        self.assertNotIn('Subtotal',result)
        self.assertIn('múltiplos de 2 packs',self.send('producto 2: 9 packs'))
        self.assertIn('8 packs (4 cajas)',self.send('producto 2: 8 packs'))
        self.assertIn('Total con impuestos $225.840',self.send('total'))

    def test_copilot_reuses_only_the_rendered_draft_until_approval(self):
        self.send(RUT)
        self.chat.edit(P,mode=service.COPILOT)
        self.post.return_value = FIRST_RESULT
        self.send(FIRST)
        source = self.view()['messages'][-1]['seq']
        draft = self.chat.suggest(P,source)
        self.assertEqual(self.chat.suggest(P,source),draft)
        self.assertTrue(self.view()['erp_draft'] and self.view()['interpreted'])
        self.assertEqual(self.view()['draft'],draft)
        self.assertEqual(self.view()['checkout']['count'],0)
        self.chat.send(P,draft,'approved')
        self.assertEqual(self.view()['checkout']['count'],2)
        self.post.assert_called_once()
        self.assertEqual(self.chat.usage()['calls'],1)

    def test_identity_change_and_delayed_interpretation_never_send_old_cart(self):
        self.send(RUT)
        def takeover(*args,**kwargs):
            self.chat.edit(P,mode=service.MANUAL)
            return FIRST_RESULT
        self.post.side_effect = takeover
        self.gateway.send.reset_mock()
        with self.assertRaises(service.Conflict):
            self.send(FIRST)
        self.assertNotIn('checkout',self.view())
        self.gateway.send.assert_not_called()
        self.assertEqual(self.chat.usage()['calls'],1)

    def test_verified_suggestions_never_leave_the_erp_flow(self):
        self.catalog.customer.return_value = dict(verified=True,variants=[3,1])
        self.catalog.history.return_value = dict(verified=True,purchases=[
            dict(date='2026-12-10',items=[dict(name='ESCUDO SILVER LATA 470 CC',quantity='48')])])
        self.send(RUT)
        self.assertIn('Escudo Silver',self.send(HISTORY))
        self.assertIn('Cuántas',self.send('1'))
        self.send('2 cajas')
        self.assertIn('Conservé tu lista',self.send(HISTORY))
        self.assertEqual(self.view()['checkout']['count'],1)
        self.catalog.customer.return_value = dict(verified=False,variants=[])
        self.send('10.000.013-k')
        self.assertNotIn('Escudo',self.send(HISTORY))
        self.assertEqual(self.view()['checkout']['count'],0)
        self.post.assert_not_called()

    def test_invalid_tool_plan_does_not_mutate_cart_or_call_model_again(self):
        self.send(RUT)
        self.send('1 caja de Cristal clásica 470')
        self.post.return_value = output(('escudo',4,'box'))
        self.assertNotIn('Subtotal',self.send('no necesito 4 packs de Escudo'))
        self.assertEqual(self.view()['checkout']['count'],1)
        self.assertIsNone(conversation.model_input('4 packs, ' + RUT,{'cart':[]}))
        self.assertIsNone(conversation.model_input('4 packs, nombre@example.cl',{'cart':[]}))
        self.assertIsNone(conversation.decode('{"precio":1}',FIRST,{'cart':[]},None))
        self.post.assert_not_called()
        self.model.assert_not_called()

    def test_same_poll_refines_first_list_and_question_never_swallows_product(self):
        self.send(RUT)
        result = self.send(HISTORY,FIRST,SECOND)
        self.assertIn('confirmar este WhatsApp',result)
        self.assertIn('10 packs',result)
        self.assertEqual(self.view()['checkout']['count'],2)
        self.assertIn('10 cajas de 24',self.send('la normal'))
        self.assertIn('Total con impuestos $240.240',self.send('total'))
        self.post.assert_called_once()

    def test_only_the_compatible_missing_quantity_changes(self):
        self.send(RUT)
        self.send(FIRST)
        self.send('10 packs')
        self.assertEqual([l['amount'] for l in self.view()['checkout']['lines']],['','10 packs'])
        self.send('10 cajas')
        self.assertIn('10 packs (5 cajas)',self.send('la normal'))
        self.assertIn('Total con impuestos $240.240',self.send('total'))
        self.post.assert_called_once()

    def test_model_may_not_swap_brands_or_formats(self):
        request = 'ponme 10 cajitas de cristal 470 y 5 cajitas de escudo 470'
        def resolve(first,second):
            body=output((first,10,'box'),(second,5,'box')).json()['output'][-1]['content'][0]['text']
            return conversation.decode(body,request,{'cart':[]},None)
        self.assertIsNone(resolve('escudo 470','cristal 470'))
        self.assertIsNone(resolve('cristal 350','escudo 470'))
        self.assertIsNotNone(resolve('cristal 470','escudo 470'))

    def test_sensitive_free_text_does_not_fall_through_to_the_model(self):
        self.send(RUT)
        with self.assertRaises(service.Conflict):
            self.send('mi correo es cliente@example.invalid')
        self.model.assert_not_called()
        self.post.assert_not_called()
