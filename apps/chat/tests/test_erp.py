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
        self.assertIn('$443.520', answer)
        self.assertNotIn('Ultra', answer)
        self.chat.ingest(PHONE)
        self.assertEqual(self.gateway.send.call_count, 2)
        self.assertEqual(self.catalog.load.call_count, 2)
        self.catalog.load.assert_called_with(fresh=True)
        self.model.assert_not_called()
        self.assertEqual(self.chat.usage()['calls'],0)

    def test_exact_and_carton_format(self):
        self.assertIn('$592.589', self.receive('cotiza 20 cajas de Cristal clásica lata 470 cc')['messages'][-1]['body'])
        self.assertIn('stock suficiente',self.receive('quiero 21 cajas de Cristal Ultra 470')['messages'][-1]['body'])
        self.assertIn('múltiplos',self.receive('precio 3 unidades de Cristal Ultra 470')['messages'][-1]['body'])
        self.model.assert_not_called()

    def test_unknown_stale_quantity_and_repeat(self):
        self.receive('precio Cristal ultra 470')
        result = self.receive('2 cajas')['messages'][-1]['body']
        self.assertIn('48 unidades',result)
        for text in ('2 cajas', 'cotiza 2 cajas de Cristal y 5 de otra', 'cancelar 3 cajas de Cristal',
                     'quiero 20 cajas de bebida inexistente', 'precio Cristal 47'):
            self.assertNotIn('$',self.receive(text)['messages'][-1]['body'])
        self.receive('cotizar 20 cajas de Cristal 470')
        self.clock.return_value+=905
        self.assertNotIn('$', self.receive('1')['messages'][-1]['body'])
        self.model.assert_not_called()

    def test_menu_does_not_reuse_changed_format(self):
        self.receive('cotizar 20 cajas de Cristal 470')
        self.items[0].update(sec=12)
        self.assertNotIn('$',self.receive('opción 1')['messages'][-1]['body'])
        self.model.assert_not_called()

    def test_copilot_must_approve_and_manual_has_no_lookup(self):
        self.chat.edit(PHONE,mode=service.MANUAL)
        self.receive('20 cajas de Cristal Ultra 470')
        self.catalog.load.assert_not_called()
        self.chat.edit(PHONE,mode=service.COPILOT)
        source=self.receive('20 cajas de Cristal Ultra 470')['messages'][-1]['seq']
        for _ in range(2):
            self.assertIn('$592.589', self.chat.suggest(PHONE,source))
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
