"""End-to-end local pilot scenarios with invented catalog data and no live sends."""
import unittest
from unittest.mock import Mock, patch

import erp
import luna
import service
from catalog import Catalog, CatalogError
from db import Database
from gowa import Gowa

PHONE = '56900000001'
STAMP = 1800000000


def row(variant=1, name='Cristal lata 470 CC (SEC 24)', **extras):
    return dict(dict(id=variant, name=name, barcode=f'000000{variant}', type='CERVEZAS',
                     sec=24, step=24, price='1234.56', stock=480, stock_at=STAMP-600,
                     price_at=STAMP-200), **extras)


class QuotationPilot(unittest.TestCase):
    def setUp(self):
        self.clock = self.enterContext(patch.object(service, 'now', return_value=STAMP))
        self.model = self.enterContext(patch.object(luna, 'generate', return_value=dict(
            body='Por confirmar.', model=luna.MODEL, cost_usd_micro=24, input_tokens=80, output_tokens=32)))
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.gateway = Mock(spec=Gowa)
        self.events = []
        self.gateway.messages.side_effect = lambda p, since: [r for r in self.events if r['ts']>=since]
        self.gateway.send.side_effect = lambda p, b, idempotency_key: 'out-'+idempotency_key
        self.catalog = Mock(spec=Catalog, configured=True)
        self.items = [row(), row(2,'Cristal Ultra lata 470cc (SEC 24)'),
                      row(3,'Pack Cristal lata x 6 unid 470 cc (SEC 4)', sec=4, step=4),
                      row(4,'Cristal lata 350 cc (SEC 24)')]
        self.catalog.load.return_value = dict(items=self.items, checked_at=STAMP)
        self.chat = service.Chat(self.db, self.gateway, 'test-key', {PHONE:'Prueba'}, self.catalog)
        self.chat.edit(PHONE, mode=service.AUTO)
        self.catalog.customer.return_value = dict(verified=False,variants=[])
        self.receive('12.345.678-5')
        self.gateway.send.reset_mock()
        self.catalog.customer.reset_mock()

    def receive(self, body):
        self.clock.return_value += 2
        self.events.append(dict(id='in-'+str(len(self.events)), body='!prueba '+body,
                                ts=self.clock.return_value, outgoing=False))
        self.chat.ingest(PHONE)
        return self.chat.snapshot()['contacts'][0]

    def test_menu_rechecks_exact_variant_and_skips_openai(self):
        question = self.receive('hola quiero 20 cajas de cristal 470 porfa')['messages'][-1]
        self.assertEqual(question['author'], 'erp')
        self.assertIn('1. Cristal lata 470',question['body'])
        self.assertIn('2. Cristal Ultra',question['body'])
        self.assertNotIn('Pack',question['body'])
        self.assertNotIn('$',question['body'])
        self.items.reverse()
        self.items[-1].update(price='924')
        answer = self.receive('1')['messages'][-1]['body']
        self.assertIn('20 cajas de 24', answer)
        self.assertIn('480 unidades', answer)
        self.assertIn('$924 por unidad',answer)
        self.assertNotIn('$443.520',answer)
        answer=self.receive('total')['messages'][-1]['body']
        self.assertIn('$443.520', answer)
        self.assertNotIn('Ultra', answer)
        self.chat.ingest(PHONE)
        self.assertEqual(self.gateway.send.call_count, 3)
        self.assertEqual(self.catalog.load.call_count, 3)
        self.catalog.load.assert_called_with(fresh=True)
        self.model.assert_not_called()
        self.assertEqual(self.chat.usage()['calls'],0)

    def test_exact_and_carton_format(self):
        preview=self.receive('cotiza 20 cajas de Cristal clásica lata 470 cc')['messages'][-1]['body']
        self.assertIn("por unidad",preview)
        self.assertNotIn('$592.589',preview)
        self.assertIn('$592.589',self.receive('subtotal')['messages'][-1]['body'])
        self.receive('nueva cotización')
        self.assertIn('stock suficiente',self.receive('quiero 21 cajas de Cristal Ultra 470')['messages'][-1]['body'])
        self.assertIn('múltiplos',self.receive('producto 1: 3 unidades de Cristal Ultra 470')['messages'][-1]['body'])
        self.model.assert_not_called()

    def test_unknown_stale_quantity_and_repeat(self):
        self.receive('precio Cristal ultra 470')
        result = self.receive('2 cajas')['messages'][-1]['body']
        self.assertIn('48 unidades',result)
        for text in ('2 cajas', 'cotiza 2 cajas de Cristal y 5 de otra', 'cancelar 3 cajas de Cristal',
                     'quiero 20 cajas de bebida inexistente', 'precio Cristal 47'):
            self.assertNotIn('$',self.receive(text)['messages'][-1]['body'])
        self.receive('vaciar')
        self.receive('cotizar 20 cajas de Cristal 470')
        self.clock.return_value+=905
        self.assertNotIn('$', self.receive('1')['messages'][-1]['body'])
        self.model.assert_not_called()

    def test_menu_does_not_reuse_changed_format(self):
        self.receive('vaciar')
        self.receive('cotizar 20 cajas de Cristal 470')
        self.items[0].update(sec=12)
        self.assertNotIn('$',self.receive('opción 1')['messages'][-1]['body'])
        self.model.assert_not_called()

    def test_copilot_must_approve_and_manual_has_no_lookup(self):
        self.chat.edit(PHONE,mode=service.MANUAL)
        self.receive('20 cajas de Cristal Ultra 470')
        self.catalog.load.assert_not_called()
        self.chat.edit(PHONE,mode=service.COPILOT)
        claim=self.receive('12.345.678-5')['messages'][-1]['seq']
        greeting=self.chat.suggest(PHONE,claim)
        self.assertNotIn('checkout',self.chat.snapshot()['contacts'][0])
        self.chat.send(PHONE,greeting,'confirm-rut')
        self.gateway.send.reset_mock()
        source=self.receive('20 cajas de Cristal Ultra 470')['messages'][-1]['seq']
        for _ in range(2):
            self.assertIn('por unidad', self.chat.suggest(PHONE,source))
        self.catalog.load.assert_called_once_with(fresh=True)
        self.assertTrue(self.chat.snapshot()['contacts'][0]['erp_draft'])
        self.clock.return_value+=121
        self.items[1].update(stock=5)
        self.assertNotIn('$', self.chat.suggest(PHONE,source))
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()

    def test_erp_failure_never_uses_model_or_sends(self):
        self.catalog.load.side_effect=CatalogError('ERP no disponible')
        with self.assertRaises(service.Conflict):
            self.receive('20 cajas de Cristal Ultra 470')
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()

    def test_intervening_phone_message_prevents_auto_quote(self):
        def extra(**kwargs):
            self.events.append(dict(id='new', body='ya respondí', ts=self.clock.return_value, outgoing=True))
            return dict(items=self.items,checked_at=STAMP)
        self.catalog.load.side_effect=extra
        with self.assertRaises(service.Conflict):
            self.receive('20 cajas de Cristal Ultra 470')
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()

    def test_only_ordinary_conversation_uses_luna(self):
        self.receive('20 cajas de Cristal Ultra 470')
        response=self.receive('¿Cuándo despachan a Melinka?')
        self.assertIn('jueves o viernes',response['messages'][-1]['body'])
        self.model.assert_not_called()
        response=self.receive('¿Cómo funciona la distribución en las islas?')
        self.assertEqual(response['messages'][-1]['author'],'ai')
        self.model.assert_called_once()
        self.assertNotIn('$',str(self.model.call_args))
        self.assertEqual(self.chat.usage()['calls'],1)

    def test_operator_can_find_packs_and_search_barcodes(self):
        self.assertEqual([i['id'] for i in erp.matches(self.items,'0000003')],[3])
        self.assertEqual(len(erp.matches(self.items,'Cristal 470')),3)
        self.assertEqual(len(erp.matches(self.items,'Cristal 47')),0)
        self.assertEqual(erp.matches(self.items,'!!!'),[])
        with self.assertRaises(CatalogError):
            self.chat.quote(PHONE,999,1,'box')

    def test_list_retains_original_choices_and_reprices_all_lines(self):
        self.items.extend([row(5,"Escudo Silver 470cc",price='500'),row(6,"Escudo Lager 470cc")])
        menu = self.receive("hola, 20 cajas de cristal 470 y 5 cajas de escudo 470")['messages'][-1]['body']
        self.assertIn("Producto 1 de 2",menu)
        self.assertNotIn('SEC',menu)
        menu = self.receive("la clásica")['messages'][-1]['body']
        self.assertIn("Producto 2 de 2",menu)
        self.assertNotIn('$',menu)
        self.items[0].update(price="777.5")
        self.items.reverse()
        body = self.receive("Silver")['messages'][-1]['body']
        self.assertIn('20 cajas de 24', body)
        self.assertIn('5 cajas de 24', body)
        self.assertIn('Escudo Silver',body)
        self.assertNotIn('Subtotal',body)
        body=self.receive('total')['messages'][-1]['body']
        self.assertIn('$373.200',body)
        self.assertIn('$60.000',body)
        self.assertIn('Total con impuestos $433.200',body)
        self.assertNotIn('Ultra',body)
        self.assertNotIn('SEC',body)
        self.assertEqual(self.catalog.load.call_count,4)
        self.assertEqual(self.chat.usage()['calls'],0)
        self.model.assert_not_called()

    def test_list_never_returns_incomplete_total_or_duplicate(self):
        self.items[0].update(stock=479)
        incomplete = self.receive("20 cajas de cristal clásica 470 + 5 cajas de cristal ultra 470")['messages'][-1]
        self.assertIn('No hay stock suficiente',incomplete['body'])
        self.assertNotIn('Subtotal', incomplete['body'])
        self.assertNotIn('Total', incomplete['body'])
        self.receive('vaciar')
        duplicate = self.receive("11 cajas de cristal clásica 470 y 9 cajas de cristal clásica 470")['messages'][-1]
        self.assertIn("dos veces", duplicate['body'])
        self.assertNotIn('$', duplicate['body'])
        self.model.assert_not_called()

    def test_fix_only_unresolved_product(self):
        menu = self.receive("20 cajas de cristal clásica 470 y 5 cajas de marca desconocida")['messages'][-1]
        self.assertIn("producto 2 de 2",menu['body'])
        self.assertNotIn('$', menu['body'])
        invalid = self.receive("producto 1: 1 caja de cristal ultra 470")['messages'][-1]
        self.assertNotIn('$',invalid['body'])
        quote = self.receive("producto 2: 5 cajas de cristal Ultra 470")['messages'][-1]
        self.assertIn('20 cajas', quote['body'])
        self.assertIn('5 cajas', quote['body'])
        self.assertNotIn('Total con impuestos',quote['body'])
        self.assertIn('Total con impuestos $740.736', self.receive('total')['messages'][-1]['body'])
        self.model.assert_not_called()

    def test_cart_correct_shortage_then_reprice_both_without_ai(self):
        self.items[0].update(stock=24)
        incomplete = self.receive("Hola, necesito cotizar 2 cajas de Cristal clásica 470 y 1 caja de Cristal Ultra 470")['messages'][-1]['body']
        self.assertIn("!prueba producto 1:",incomplete)
        self.assertNotIn("Subtotal",incomplete)
        self.items[1].update(price="1000")
        body = self.receive("producto 1: 1 caja de Cristal clásica 470")['messages'][-1]['body']
        self.assertNotIn("Subtotal",body)
        body = self.receive('total')['messages'][-1]['body']
        self.assertIn("Subtotal $29.629",body)
        self.assertIn("Subtotal $24.000",body)
        self.assertIn("Total con impuestos $53.629",body)
        self.assertEqual(self.catalog.load.call_count,3)
        self.model.assert_not_called()

    def test_multiple_products_copilot_unapproved_menu_has_no_power(self):
        self.chat.edit(PHONE,mode=service.COPILOT)
        source=self.receive("3 cajas de cristal 470 y 1 caja de cristal 350")['messages'][-1]['seq']
        menu=self.chat.suggest(PHONE,source)
        self.assertIn('Producto 1',menu)
        other=self.receive("1")['messages'][-1]['seq']
        self.assertNotIn('$', self.chat.suggest(PHONE,other))
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()

    def test_multi_rechecks_stock_after_choice_and_uses_only_current_selection(self):
        self.receive("2 cajas de cristal 350 y 3 cajas de cristal 470")
        self.items[-1].update(stock=None)
        pending=self.receive("la Ultra")['messages'][-1]['body']
        self.assertIn("confirmar la disponibilidad",pending)
        self.assertIn("Ultra",pending)
        self.assertNotIn('Subtotal', pending)
        self.receive('vaciar')
        self.items[-1].update(stock=480)
        self.receive("2 cajas de cristal 350 y 3 cajas de cristal 470")
        self.items[-1].update(sec=12)
        changed=self.receive('1')['messages'][-1]['body']
        self.assertIn('Cambió', changed)
        self.assertNotIn('$', changed)
        self.model.assert_not_called()
