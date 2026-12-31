"""Simulated Melinka customers only. All ERP, model and WhatsApp calls are mocked."""
from unittest import TestCase
import json

import service
import conversation
import customer_care
if __package__:
    from . import test_route_examples as route
else:
    import test_route_examples as route

P, RUT = route.flow.P, route.flow.RUT


class CareTests(TestCase):
    send = route.RouteExamples.send
    view = route.RouteExamples.view
    cart = route.RouteExamples.cart
    tearDown = route.RouteExamples.tearDown

    def setUp(self):
        route.RouteExamples.setUp(self)
        self.by_id = {v['id']:v for v in self.items}
        self.catalog.customer.return_value=dict(verified=True,variants=[121,111,122])
        def invoice(day,*lines):
            return dict(date=day,items=[dict(name=self.by_id[vid]['name'],quantity=str(qty)) for vid,qty in lines])
        self.invoices = [
            invoice('2026-10-16',(111,6),(111,12),(121,24)),
            invoice('2026-10-16',(112,12),(121,12)),
            invoice('2026-10-09',(111,12),(123,6)),
        ]
        self.catalog.history.return_value = dict(verified=True,purchases=self.invoices)

    def test_case_sizes_in_suggestions_and_cart_before_the_total(self):
        suggestions = self.send(RUT)
        self.assertIn('por caja de 12 unidades',suggestions)
        self.assertIn('por caja de 6 unidades',suggestions)
        reply = self.send('1 caja de Vital sin gas 600')
        self.assertIn('por caja de 12 unidades',reply)
        self.assertIn('12 unidades por caja',self.send('qué llevo'))

    def test_optional_complement_is_not_in_total_or_user_cart(self):
        self.send(RUT)
        first = self.send('1 caja de Vital sin gas 600')
        self.assertIn('Vital C/Gas',first)
        self.assertEqual(len(self.cart()),1)
        self.assertNotIn('C/Gas',self.send('qué llevo'))
        self.assertIn('Total con impuestos $12.000',self.send('total'))
        self.assertEqual(len(self.cart()),1)

    def test_explicit_complement_and_edit_with_gas(self):
        self.send(RUT)
        self.send('1 caja de Vital sin gas 600')
        self.assertIn('C/Gas',self.send('qué más me recomiendas?'))
        self.send('agrega 2 cajas de la sugerencia')
        self.assertEqual([l['quantity'] for l in self.cart()],[1,2])
        self.send('súmale dos cajas a la de sin gas')
        self.assertEqual([l['quantity'] for l in self.cart()],[3,2])
        self.assertIn('¿Quieres',self.send('listo'))
        self.assertIn('Total con impuestos $60.000',self.send('si dale'))

    def test_no_alternate_if_stale_out_of_stock_or_different_format(self):
        original = self.by_id[122].copy()
        for change in (dict(price=None),dict(stock=11),dict(sec=2),
                       dict(name='VITAL C/GAS 1.6 LT'),dict(stock_at=1)):
            self.by_id[122].update(original)
            self.by_id[122].update(change)
            self.send(RUT)
            self.assertNotIn('C/Gas',self.send('1 caja de Vital sin gas 600'))
            self.send('agrega 1 caja de la sugerencia')
            self.assertEqual(len(self.cart()),1)

    def test_offer_must_be_rechecked_and_never_implicitly_accepted(self):
        self.send(RUT)
        self.send('1 caja de Vital sin gas 600')
        self.by_id[122]['price']='1020'
        self.assertIn('Conservé',self.send('agrega 1 caja de la sugerencia'))
        self.assertEqual(len(self.cart()),1)
        self.assertIn('$1.020',self.send('complemento'))
        self.send('sí')
        self.assertEqual(len(self.cart()),1)

    def test_restock_groups_same_date_excludes_selected_and_has_reasons(self):
        self.send('qué me falta reponer')
        menu=self.send(RUT)
        self.assertIn('en 2 fechas distintas',menu)
        self.assertIn('no figura en la última factura',menu)
        self.assertNotIn('2026',menu)
        self.assertNotIn('2026',json.dumps(self.chat._session(P)))
        self.send('1 caja de Vital sin gas 600')
        second = self.send('qué me falta reponer?')
        self.assertNotIn('S/Gas',second)
        self.assertIn('Conservé tu lista',second)
        self.assertEqual(len(self.cart()),1)
        self.assertIn('Total con impuestos $12.000',self.send('total'))

    def test_last_purchase_advice_targets_only_the_most_recent_invoice(self):
        self.send(RUT)
        menu = self.send('¿Qué me recomiendas de mi último pedido?')
        self.assertIn('última factura',menu)
        self.assertIn('Vital S/Gas',menu)
        self.assertIn('Coca Cola Desechable',menu)
        self.assertNotIn('C/Gas',menu)
        self.assertNotIn('Zero',menu)
        self.assertNotIn('2026',menu)
        self.assertEqual(self.cart(),[])

    def test_repeat_quotes_only_most_recent_invoice_at_current_prices(self):
        self.send(RUT)
        self.by_id[111]['price'] = '2000'
        draft=self.send('cotízame mi última factura')
        self.assertIn('más de una factura',draft)
        self.assertIn('18 unidades',draft)
        self.assertIn('$2.000 por unidad',draft)
        self.assertNotIn('Zero',draft)
        self.assertNotIn('Subtotal',draft)
        self.assertEqual([l['quantity'] for l in self.cart()],[18,24])
        self.assertIn('lista abierta',self.send('repite mi último pedido'))
        self.assertEqual(json.loads(conversation.model_input('otra cosa',self.chat._session(P)))['lista'],[])
        self.assertIn('Total con impuestos $60.000',self.send('total'))

    def test_missing_ambiguous_or_fractional_rows_cannot_create_partial_quotes(self):
        self.send(RUT)
        line=self.invoices[0]['items'][1]
        old=line.copy()
        for change in (dict(quantity='1.5'),dict(name='Desconocido')):
            line.update(old)
            line.update(change)
            self.assertIn('incompleta',self.send('cotiza mi última compra'))
            self.assertEqual(self.cart(),[])
        line.update(old)
        self.items.append(dict(self.by_id[111],id=999))
        self.assertIn('incompleta',self.send('cotiza mi última compra'))
        self.assertEqual(self.cart(),[])

    def test_repeat_packs_are_counted_as_billed_not_individual_cans(self):
        self.invoices[0]['items']=[dict(name=self.by_id[4]['name'],quantity='4')]
        self.send(RUT)
        self.assertIn('4 packs',self.send('cotiza mi última factura'))
        self.assertEqual(self.cart()[0]['unit'],'pack')

    def test_history_refused_to_unverified_and_expired_profiles(self):
        self.catalog.customer.return_value=dict(verified=False,variants=[])
        self.send(RUT)
        for ask in ('cotiza mi última factura','qué me falta reponer'):
            self.assertIn('confirme este WhatsApp',self.send(ask))
        self.catalog.history.assert_not_called()
        self.catalog.customer.return_value=dict(verified=True,variants=[121])
        self.send(RUT)
        self.catalog.history.return_value=dict(verified=False,purchases=[])
        self.assertIn('venció',self.send('cotiza mi última factura'))
        self.assertNotIn(P,self.chat.profiles)
        self.assertFalse(self.cart())

    def test_explicit_handoff_stops_automation_and_preserves_the_list_for_staff(self):
        self.send(RUT)
        self.send('1 caja de Vital sin gas 600')
        before=len(self.gateway.send.call_args_list)
        answer=self.send('quiero hablar con una persona')
        self.assertIn('pendiente',answer)
        self.assertEqual(self.view()['mode'],service.MANUAL)
        self.assertEqual(self.view()['unread'],1)
        self.assertIn('Atención solicitada',self.view()['issue'])
        self.assertEqual(self.view()['checkout']['count'],1)
        self.assertNotIn(P,self.chat.profiles)
        self.send('hola')
        self.assertEqual(len(self.gateway.send.call_args_list),before+1)

    def test_transfer_is_not_an_order_or_a_stock_reservation(self):
        self.send(RUT)
        self.assertIn('!prueba vendedor',self.send('tienen descuentos?'))
        self.assertEqual(self.view()['mode'],service.AUTO)
        self.assertIn('por confirmar',self.send('confirmo el pedido'))
        self.assertEqual(self.view()['mode'],service.MANUAL)

    def test_copilot_handoff_only_applies_when_draft_sent(self):
        self.chat.edit(P,mode=service.COPILOT)
        self.send('vendedor')
        source=self.view()['messages'][-1]['seq']
        draft=self.chat.suggest(P,source)
        self.assertEqual(self.view()['mode'],service.COPILOT)
        self.chat.send(P,draft,'staff-manual')
        self.assertEqual(self.view()['mode'],service.MANUAL)

    def test_too_long_does_not_get_truncated_or_forget_cart(self):
        self.send(RUT)
        self.send('1 caja de Vital sin gas 600')
        self.assertIn('en partes',self.send('jugo '*950))
        self.assertEqual(len(self.cart()),1)
        self.assertNotIn('jugo '*5,json.dumps(self.view()))

    def test_signed_or_fractional_quantities_are_never_positive_acceptances(self):
        self.send(RUT)
        self.send('1 caja de Vital sin gas 600')
        for t in ('agrega -1 caja de la sugerencia','agrega 1,5 cajas de la sugerencia',
                  'no agrega 1 caja de la sugerencia','agrega 1 caja de la sugerencia?'):
            self.send(t)
            self.assertEqual(len(self.cart()),1)
        self.send('agrega una caja de la sugerencia porfa')
        self.assertEqual(len(self.cart()),2)

    def test_handoff_in_bursts_and_no_guessed_freight(self):
        self.assertIn('vendedor',self.send('¿Cuánto cuesta el despacho a Melinka?'))
        for parts in (('hola','vendedor'),('quiero hablar con un vendedor','por favor'),
                      ('confirmo el pedido','gracias')):
            self.chat.edit(P,mode=service.AUTO)
            self.send(*parts)
            self.assertEqual(self.view()['mode'],service.MANUAL)

    def test_public_chat_guard(self):
        for risky in ('Ya reservamos tus cajas','Tu pedido quedó confirmado y te llegará mañana',
                      'Listo, te lo despacho mañana','Se despacha mañana','Vale $24.000', 'Tu pedido está confirmado y llega el jueves',
                      'Te reservé 10 cajas', 'Tenemos stock para tu pedido'):
            self.assertIn('vendedor',customer_care.checked_reply(risky))
        self.assertEqual(customer_care.checked_reply('¿Qué formato buscas?'),'¿Qué formato buscas?')

    def test_case_content_question_preserves_the_cart_and_prompt(self):
        self.send(RUT)
        self.send('1 caja de Vital sin gas 600')
        self.send('agrega 2 cajas de la sugerencia')
        before = self.cart()
        self.assertIn('línea',self.send('¿Cuántas trae la caja?'))
        self.assertIn('12 unidades',self.send('la Vital sin gas'))
        self.assertIn('C/Gas',self.send('cuantas trae la caja de la vital con gas'))
        self.assertIn('línea',self.send('¿cuántas unidades vienen por caja?'))
        self.assertIn('S/Gas',self.send('1'))
        self.assertEqual(before,self.cart())
        self.assertIn('Total con impuestos $36.000',self.send('total'))

    def test_box_request_before_order_and_inside_pack(self):
        self.send(RUT)
        self.assertIn('12 unidades',self.send('cuántas trae la caja de Vital con gas 600 cc?'))
        self.assertEqual(self.cart(),[])
        self.send('10 packs de cristal x12 lata 350')
        self.assertIn('2 packs de 12 unidades (24 unidades en total)',self.send('cuántas trae la caja?'))

    def test_bare_increment_never_selects_an_unsolicited_offer(self):
        self.send(RUT)
        self.send('1 caja de Vital sin gas 600')
        self.send('súmale dos cajas')
        self.assertEqual([l['refs'][0][0] for l in self.cart()],[121])
        self.assertEqual(self.cart()[0]['quantity'],3)

    def test_mixed_handoff_beats_an_unconfirmed_new_order_and_rut(self):
        for batch in (('2 cajas de Vital sin gas 600','vendedor'),(RUT,'quiero hablar con una persona')):
            self.chat.edit(P,mode=service.AUTO)
            self.assertIn('pendiente',self.send(*batch))
            self.assertEqual(self.view()['mode'],service.MANUAL)
            self.catalog.history.assert_not_called()
            self.assertNotIn(P,self.chat.profiles)

    def test_history_advice_and_repeat_across_multiple_messages(self):
        self.send(RUT)
        self.assertIn('Compras facturadas',self.send('Hola','historial','por favor'))
        self.assertIn('2 fechas distintas',self.send('buenas','qué me falta reponer'))
        self.assertIn('18 unidades',self.send('cotiza mi última factura','gracias'))

    def test_no_budget_leaves_customer_in_checkout_with_cart_and_safe_answers(self):
        from unittest.mock import patch
        self.send(RUT)
        self.send('1 caja de Vital sin gas 600')
        with patch.object(service,'MAX_CALLS',0):
            self.assertIn('jueves o viernes',self.send('¿Cuándo despachan a Melinka?'))
            self.assertIn('vendedor',self.send('¿Tienen sucursal cerca?'))
            self.assertEqual(self.view()['mode'],service.AUTO)
            self.assertIn('Total con impuestos $12.000',self.send('total'))

    def test_delivery_and_confusion_do_not_mutate_the_open_menu(self):
        self.send(RUT)
        self.send('2 cajas de Vital 600')
        before = self.cart()
        self.assertIn('jueves o viernes',self.send('¿Qué días hacen los despachos a Melinka?'))
        self.assertIn('producto 1',self.send('no entendí'))
        self.assertEqual(self.cart(),before)
        self.assertEqual(self.view()['mode'],service.AUTO)

    def test_complaint_is_for_staff_not_a_new_purchase(self):
        self.send(RUT)
        self.send('1 caja de Vital sin gas 600')
        answer = self.send('Me faltaron 2 cajas')
        self.assertIn('Lamento',answer)
        self.assertEqual(self.view()['mode'],service.MANUAL)
        self.assertEqual(self.view()['checkout']['stage'],'handoff')
        self.assertEqual(self.cart()[0]['quantity'],1)

    def test_spoken_gas_answers_and_unknown_side_question_do_not_add_lines(self):
        self.send(RUT)
        self.send('1 caja de Vital 600 cc')
        self.assertIn('S/Gas',self.send('la que no tiene gas'))
        self.send('agrega dos cajas de la sugerencia')
        self.send('cuántas trae la caja')
        self.assertIn('C/Gas',self.send('la que tiene gas'))
        self.send('tienes marcaprueba?')
        self.assertEqual([l['refs'][0][0] for l in self.cart()],[121,122])
        self.assertIn('Total con impuestos $36.000',self.send('total'))
