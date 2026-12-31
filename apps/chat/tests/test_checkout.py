"""Exercise the real session store with mock GOWA, synthetic ERP and no API calls."""
import json
import unittest
from unittest.mock import Mock,patch

from db import Database
from gowa import Gowa
from catalog import Catalog,CatalogError
import checkout
import identity
import service

P = '56900000001'
OTHER = '56900000002'
STAMP = 1800000000
RUT = '12.345.678-5'


class CheckoutTests(unittest.TestCase):
    def setUp(self):
        self.time = self.enterContext(patch.object(service,'now',return_value=STAMP))
        self.model = self.enterContext(patch.object(service.luna,'generate',return_value=dict(
            body='Respuesta de prueba',model='mock',cost_usd_micro=1,input_tokens=2,output_tokens=4)))
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.events = {P:[],OTHER:[]}
        self.gateway = Mock(spec=Gowa)
        self.gateway.messages.side_effect = lambda p,since:[m for m in self.events[p] if m['ts']>=since]
        self.gateway.send.side_effect = lambda p,b,idempotency_key: 'msg-'+idempotency_key
        self.catalog = Mock(spec=Catalog,configured=True)
        self.catalog.customer.return_value = dict(verified=False,variants=[])
        self.items = [dict(id=i,name=name,barcode='000'+str(i),type='Cerveza',stock=1000,
                           price=str(700+i),sec=24,step=24,stock_at=STAMP,price_at=STAMP)
                      for i,name in enumerate(['CRISTAL LATA 470 CC (SEC 24)',
                                              'CRISTAL ULTRA LATA 470 CC (SEC 24)',
                                              'ESCUDO SILVER LATA 470 CC (SEC 24)'],1)]
        self.catalog.load.return_value = dict(items=self.items,checked_at=STAMP)
        self.chat = service.Chat(self.db,self.gateway,'local',{P:'Uno',OTHER:'Dos'},self.catalog,demo_phone=P)
        for p in self.events:
            self.chat.edit(p,mode=service.AUTO)

    def send(self,*messages,phone=P):
        stream = self.events[phone]
        for text in messages:
            self.time.return_value += 2
            stream.append(dict(id=str(len(stream)),body='!prueba '+text,ts=self.time.return_value,outgoing=False))
        self.chat.ingest(phone)
        return self.chat.latest(phone,1)[0]['body']

    def view(self,phone=P):
        return next(c for c in self.chat.snapshot()['contacts'] if c['phone']==phone)

    def test_demo_only_primary_and_default_off(self):
        settings = dict(GOWA_TEST_PHONE=P,CHAT_EXTRA_TESTS=json.dumps({OTHER:'Dos'}),
                        CHAT_DATABASE_URL=':memory:',GOWA_URL='http://gowa',GOWA_DEVICE_ID='local')
        with patch.dict(service.os.environ,settings,clear=True), patch.object(service,'Gowa'):
            app = service.configured()
            self.addCleanup(app.db.close)
            self.assertEqual(app.demo_phone,P)
            self.assertIn(OTHER,app.contacts)
        self.assertIn('RUT',self.send('demo',phone=OTHER))
        self.assertNotIn('demo',self.view(OTHER)['checkout'])
        self.assertIn('RUT',self.send('1',phone=OTHER))
        denied = checkout.batch(self.catalog,P,['demo'])
        self.assertEqual(denied.options['stage'],'rut')
        stale = checkout.batch(self.catalog,OTHER,['1'],dict(demo=True,verified=False,stage='add',cart=[]))
        self.assertEqual(stale.options['stage'],'rut')
        self.catalog.customer.assert_not_called()
        self.catalog.load.assert_not_called()
        self.model.assert_not_called()

    def test_demo_uses_erp_prices_then_confirms_total_without_identity_or_ai(self):
        menu = self.send('DeMo')
        self.assertIn('Demo · Compras ficticias',menu)
        self.assertIn('1. Cristal lata',menu)
        self.assertIn('$701 por unidad',menu)
        self.assertIn('!prueba salir',menu)
        self.assertEqual(self.view()['checkout'],dict(demo=True,verified=False,stage='add',count=0))
        self.assertIn('Cuántas',self.send('1'))
        self.assertIn('48 unidades',self.send('2 cajas'))
        self.assertIn('¿Quieres',self.send('listo'))
        self.items[0].update(price='800')
        self.assertIn('actualizaron',self.send('sí'))
        self.assertIn('Total con impuestos $38.400',self.send('sí'))
        self.assertTrue(self.view()['checkout']['demo'])
        self.assertIn('Demo finalizada',self.send('salir'))
        self.assertEqual(self.view()['checkout'],dict(verified=None,stage='rut',count=0))
        self.assertIn('RUT',self.send('total'))
        self.assertTrue(all(call.kwargs=={'fresh':True} for call in self.catalog.load.call_args_list))
        self.catalog.customer.assert_not_called()
        self.model.assert_not_called()
        self.assertEqual(self.chat.usage()['calls'],0)

    def test_demo_isolates_baskets_masks_identifiers_and_expires(self):
        self.assertIn('RUT',self.send('3 cajas de Cristal Ultra 470'))
        self.send(RUT,'demo')
        self.assertNotIn(P,self.chat.identifiers)
        self.assertIn('no necesitas',self.send(RUT))
        self.assertIn('no necesitas',self.send('12345678-3'))
        self.assertNotIn(P,self.chat.identifiers)
        self.assertNotIn(RUT,json.dumps(self.view()))
        self.assertIn('!prueba salir',self.send('¿Cuándo despachan?'))
        self.assertIn('48 unidades',self.send('2 cajas de la opción 1'))
        self.assertEqual(self.view()['checkout']['count'],1)
        self.assertIn('¿Quieres',self.send('listo'))
        self.assertIn('Total con impuestos $33.648',self.send('sí'))
        self.send('vaciar')
        self.assertTrue(self.view()['checkout']['demo'])
        self.send('demo')
        self.time.return_value += checkout.TTL+1
        self.assertIn('RUT',self.send('1'))
        self.catalog.customer.assert_not_called()
        self.model.assert_not_called()

    def test_demo_skips_ambiguous_missing_price_and_insufficient_stock(self):
        self.items.append(dict(self.items[0],id=40))
        self.items[1].update(price=None)
        self.items[2].update(stock=23)
        message = self.send('demo')
        self.assertIn('No hay sugerencias',message)
        self.assertNotIn('$',message)
        self.assertIn('!prueba salir',message)
        self.items[2].update(stock=24)
        self.assertIn('1. Escudo Silver',self.send('demo'))
        self.assertIn('stock suficiente',self.send('2 cajas de la opción 1'))
        self.catalog.customer.assert_not_called()
        self.model.assert_not_called()

    def test_demo_without_catalog_does_not_fall_back_to_ai(self):
        self.catalog.configured=False
        with self.assertRaises(service.Conflict):
            self.send('demo','hola')
        self.assertEqual(self.chat.usage()['calls'],0)
        self.model.assert_not_called()
        self.gateway.send.assert_not_called()

    def test_first_prompt_invalid_rut_unverified_and_no_pii(self):
        self.assertIn('RUT',self.send('Hola'))
        self.assertIn('dígito',self.send('12345678-3'))
        self.catalog.customer.assert_not_called()
        answer = self.send(RUT)
        self.assertIn('Melinka',answer)
        self.assertNotIn('sugiero',answer)
        self.assertNotIn('registrado',answer)
        self.assertFalse(self.view()['checkout']['verified'])
        self.catalog.customer.assert_called_once_with('12345678-5',P)
        self.catalog.load.assert_not_called()
        self.assertNotIn(P,self.chat.identifiers)
        self.assertIn('por unidad',self.send('2 cajas de Cristal clásica 470'))
        self.model.assert_not_called()
        self.assertIn('jueves o viernes',self.send('¿Cuándo despachan?'))
        self.model.assert_not_called()
        self.send('¿Cómo funciona la distribución en las islas?')
        self.model.assert_called_once()
        for data in (str(self.model.call_args),json.dumps(self.view()),' '.join(self.db.raw.iterdump())):
            for secret in (RUT,'12345678','12345678-3'):
                self.assertNotIn(secret,data)

    def test_formats_lowercase_k_and_spaces_stay_private(self):
        for t,value in [(RUT,'12345678-5'),('Mi RUT es 123456785','12345678-5'),
                        ('12\u00a0345\u00a0678‑5','12345678-5'),('10.000.013-k','10000013-K'),
                        ('12.345-5','12345-5'),('Hola 12345-5','12345-5')]:
            self.assertEqual(identity.protect(t),(identity.RECEIVED,value))
            self.assertFalse(identity.safe_for_model(t))
        for invalid in ('0-0','12.345.678-6','12345678-5 y 10.000.013-K'):
            self.assertEqual(identity.protect(invalid),(identity.INVALID,None))
            self.assertFalse(identity.safe_for_model(invalid))

    def test_verified_suggestions_priced_and_filtered(self):
        self.catalog.customer.return_value=dict(verified=True,variants=[3,1,2])
        self.items[0].update(price=None)
        self.items[1].update(stock=0)
        result = self.send('Mi rut es '+RUT)
        self.assertIn('1. Escudo Silver',result)
        self.assertNotIn('Cristal',result)
        self.assertIn('$703 por unidad',result)
        self.assertNotIn('Subtotal',result)
        self.assertTrue(self.view()['checkout']['verified'])
        self.assertIn('Cuántas',self.send('1'))
        self.assertIn('72 unidades',self.send('3 cajas'))
        self.assertNotIn('Escudo',self.send('hola',phone=OTHER))
        self.assertIn('RUT',self.send('sí',phone=OTHER))
        self.catalog.customer.return_value=dict(verified=False,variants=[])
        self.assertNotIn('Escudo',self.send('10.000.013-k'))
        self.assertEqual(self.view()['checkout']['count'],0)
        self.model.assert_not_called()

    def test_request_preserved_before_identification_and_mixed_message(self):
        self.assertIn('RUT',self.send('1 caja de Escudo Silver 470'))
        self.catalog.load.assert_not_called()
        self.assertIn('Escudo Silver',self.send(RUT))
        self.assertIn('RUT',self.send('cambiar rut'))
        text = self.send('Mi RUT es '+RUT+' y quiero 2 cajas de Cristal Ultra 470')
        self.assertIn('2 cajas',text)
        self.assertIn('Ultra',text)
        self.assertNotIn('Escudo',text)
        self.assertNotIn(RUT,str(self.view()))
        self.model.assert_not_called()

    def test_add_two_then_wait_for_explicit_confirmation(self):
        self.send(RUT)
        self.items[0].update(price="765")
        first = self.send('2 cajas de Cristal clásica 470')
        self.assertLess(first.index('$765 por unidad'),first.index('$18.360 por caja'))
        self.assertNotIn('$36.720',first)
        self.assertIn('!prueba listo',first)
        second = self.send('agrega 1 caja de Cristal Ultra 470')
        self.assertIn('Cristal lata',second)
        self.assertIn('Cristal Ultra',second)
        self.assertNotIn('Subtotal',second)
        self.assertEqual(self.view()['checkout']['count'],2)
        self.assertIn('¿Quieres',self.send('eso sería'))
        self.assertNotIn('$',self.send('no'))
        self.assertIn('¿Quieres',self.send('listo'))
        self.assertEqual(self.catalog.load.call_count,2)
        total = self.send('¡Sí, por favor!')
        self.assertIn('Subtotal $36.720',total)
        self.assertIn('Subtotal $16.848',total)
        self.assertIn('Total con impuestos $53.568',total)
        self.assertIn('no reserva stock',total)
        self.assertEqual(self.catalog.load.call_count,3)
        self.assertEqual(self.view()['checkout']['stage'],'total')
        self.assertEqual(self.chat.usage()['calls'],0)
        self.model.assert_not_called()

    def test_new_price_or_stock_is_rechecked_at_checkout(self):
        self.send(RUT)
        self.send('2 cajas de Cristal clásica 470')
        self.send('listo')
        self.items[0].update(price='800')
        changed = self.send('sí')
        self.assertIn('actualizaron',changed)
        self.assertIn('$800 por unidad',changed)
        self.assertNotIn('$38.400',changed)
        self.items[0].update(stock=30)
        unavailable = self.send('sí')
        self.assertIn('stock suficiente',unavailable)
        self.assertNotIn('Total con impuestos',unavailable)
        self.assertNotIn('Total con impuestos',self.send('total'))
        self.assertIn('1 caja',self.send('producto 1: 1 caja'))
        self.assertIn('$19.200',self.send('total'))
        self.model.assert_not_called()

    def test_rapid_messages_get_one_combined_preview_before_total(self):
        preview = self.send(RUT,'1 caja de Cristal clásica 470','2 cajas de Cristal Ultra 470','listo')
        self.assertEqual(self.gateway.send.call_count,1)
        self.assertIn('Cristal lata',preview)
        self.assertIn('Cristal Ultra',preview)
        self.assertIn('¿Quieres',preview)
        self.assertNotIn('Subtotal',preview)
        self.assertEqual(self.send('sí').count('Subtotal'),2)
        self.assertEqual(self.catalog.load.call_count,2)
        self.assertNotIn('Subtotal',self.send('quitar 1'))
        self.assertNotIn('Cristal lata',self.send('total'))
        self.model.assert_not_called()

    def test_cart_lifetime_and_manual_takeover(self):
        self.send(RUT)
        self.send('1 caja de Cristal Ultra 470')
        self.time.return_value += checkout.TTL+1
        self.assertIn('RUT',self.send('total'))
        self.send(RUT)
        self.send('1 caja de Cristal Ultra 470')
        self.chat.edit(P,mode=service.MANUAL)
        self.assertNotIn('checkout',self.view())
        self.chat.edit(P,mode=service.AUTO)
        self.assertIn('RUT',self.send('total'))
        self.chat.edit(P,status='resolved')
        self.assertNotIn('checkout',self.view())
        self.model.assert_not_called()

    def test_offer_total_and_unapproved_draft(self):
        self.send(RUT)
        self.send('1 caja de Cristal Ultra 470')
        self.chat.edit(P,mode=service.COPILOT)
        self.send('2 cajas de Escudo Silver 470')
        self.chat.suggest(P,self.chat.latest(P,1)[0]['seq'])
        self.assertEqual(self.view()['checkout']['count'],1)
        self.chat.send(P,checkout.OFFER,'offer')
        self.assertEqual(self.view()['checkout']['stage'],'confirm')
        self.chat.edit(P,mode=service.AUTO)
        final = self.send('sí')
        self.assertIn('Total con impuestos',final)
        self.assertNotIn('Escudo',final)
        self.model.assert_not_called()

    def test_erp_failure_never_falls_back_to_luna(self):
        self.catalog.customer.side_effect=CatalogError('Servicio en revisión.')
        with self.assertRaises(service.Conflict):
            self.send(RUT)
        self.model.assert_not_called()
        self.gateway.send.assert_not_called()
        self.assertNotIn(RUT,str(self.view()))

    def test_disabled_catalog_cannot_forward_identity_or_answer_older_message(self):
        self.catalog.configured=False
        self.send('hola')
        self.model.reset_mock()
        with self.assertRaises(service.Conflict):
            self.send(RUT)
        self.model.assert_not_called()
        self.assertEqual(self.chat.usage()['calls'],1)
        self.assertNotIn(RUT,str(self.view()))
