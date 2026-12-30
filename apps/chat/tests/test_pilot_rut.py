"""Normal operator flow, using only synthetic data and local transports."""
import json
from unittest import TestCase

import checkout
import service
from catalog import CatalogError

if __package__:
    from . import test_history_checkout as history
else:
    import test_history_checkout as history


P, OTHER, RUT = history.P, history.OTHER, history.RUT
PILOT = dict(verified=False, pilot=True)
CUSTOMER = dict(**PILOT, variants=[3,1])
INVOICES = history.HISTORY | PILOT
UNKNOWN = dict(verified=False, variants=[])


class OperatorPilotTests(TestCase):
    send = history.RealAndDemoTests.send
    view = history.RealAndDemoTests.view

    def setUp(self):
        history.RealAndDemoTests.setUp(self)
        self.catalog.customer.return_value = CUSTOMER
        self.catalog.history.return_value = INVOICES

    def tearDown(self):
        self.post.assert_not_called()
        self.model.assert_not_called()
        self.assertEqual(self.chat.usage()['calls'],0)

    def test_plain_rut_receives_real_invoices_and_priced_suggestions_without_demo(self):
        self.assertIn('RUT', self.send('Hola'))
        result = self.send(RUT)
        self.assertNotIn('ficticias', result)
        for text in ['15/12/2026','10/12/2026','01/12/2026','72 unidades','12 packs',
                     'Opciones para reponer','1. Escudo Silver','$703 por unidad']:
            self.assertIn(text,result)
        self.catalog.customer.assert_called_once_with('12345678-5',P)
        self.catalog.history.assert_called_once_with('12345678-5',P)
        self.catalog.load.assert_called_once_with(fresh=True)
        self.assertEqual(self.view()['checkout'],dict(**PILOT,stage='add',count=0))
        self.assertIn('Escudo Silver', self.send('2 cajas de la opción 1'))
        self.assertIn('Conservé tu lista',self.send('historial'))
        self.assertIn('¿Quieres', self.send('listo'))
        self.assertIn('Total con impuestos $33.744', self.send('si dale'))
        for secret in ('12345678-5',RUT):
            self.assertNotIn(secret, ' '.join(self.db.raw.iterdump()))
        for raw in ('BEBIDA AZUL','2026-12-15','12345678'):
            self.assertNotIn(raw, json.dumps(self.chat._session(P)))

    def test_history_first_and_last_order_recommendations_keep_scope(self):
        self.assertIn('RUT', self.send('qué compré la última vez?'))
        last = self.send(RUT)
        self.assertIn('15/12/2026', last)
        self.assertNotIn('01/12/2026',last)
        self.catalog.history.assert_called_once()
        advice = self.send('que puedes recomendarme de mi pedido anterior?')
        self.assertIn('15/12/2026', advice)
        self.assertIn('Escudo Silver', advice)
        latest = self.send('qué puedes recomendarme de mi última compra?')
        self.assertIn('15/12/2026',latest)
        self.assertNotIn('01/12/2026',latest)
        self.assertIn('Escudo Silver',latest)
        self.assertIn('Escudo Silver', self.send('sugerencias'))

    def test_operator_lookup_does_not_swallow_pending_product_request(self):
        self.assertIn('RUT', self.send('2 cajas de Cristal clásica 470'))
        result = self.send(RUT)
        self.assertIn('48 unidades', result)
        self.assertNotIn('72 unidades', result)
        self.catalog.history.assert_not_called()
        self.assertIn('72 unidades', self.send('historial'))
        self.assertIn('Total con impuestos $33.648', self.send('total'))
        self.send('vaciar')
        self.assertIn('Escudo Silver',self.send('sugerencias'))

    def test_change_rut_no_match_extra_phones_and_demo_have_no_real_access(self):
        self.send(RUT)
        self.catalog.customer.return_value = UNKNOWN
        self.assertIn('Melinka', self.send('10.000.013-k'))
        self.assertNotIn('72 unidades',self.send('historial'))
        self.assertNotIn(P,self.chat.profiles)
        self.assertNotIn('pilot',self.view()['checkout'])
        self.assertIn('Melinka',self.send(RUT,phone=OTHER))
        self.assertNotIn('72 unidades',self.send('historial',phone=OTHER))
        self.assertNotIn('pilot',self.view(OTHER)['checkout'])
        self.send('demo')
        self.assertIn('ficticias',self.send('historial'))
        self.assertNotIn('pilot',self.view()['checkout'])
        self.catalog.history.assert_called_once()

    def test_expiry_disables_cached_advice_selection_and_invoice_reads(self):
        for request in ('sugerencias','1','historial'):
            self.catalog.customer.return_value = CUSTOMER
            self.catalog.history.return_value = INVOICES
            self.send(RUT)
            self.catalog.customer.return_value = UNKNOWN
            self.catalog.history.return_value = dict(verified=False,purchases=[])
            result = self.send(request)
            self.assertIn('venció',result)
            self.assertNotIn('72 unidades',result)
            self.assertNotIn('Escudo Silver',result)
            self.assertNotIn(P,self.chat.profiles)
            self.assertNotIn('pilot',self.view()['checkout'])

    def test_fifteen_minutes_cannot_be_extended_by_editing_cart(self):
        self.send(RUT)
        self.time.return_value += checkout.TTL-10
        self.send('2 cajas de Cristal clásica 470')
        self.time.return_value += 12
        self.assertIn('venció',self.send('sugerencias'))
        self.catalog.customer.assert_called_once()
        self.assertNotIn(P,self.chat.profiles)
        self.assertIn('Total con impuestos $33.648',self.send('total'))

    def test_failure_does_not_invent_data_and_can_retry(self):
        self.catalog.history.side_effect = [CatalogError('offline'),INVOICES]
        self.assertIn('!prueba historial',self.send(RUT))
        self.assertIn('72 unidades',self.send('historial'))
        self.send('cambiar rut')
        self.assertNotIn(P,self.chat.profiles)
        self.catalog.history.side_effect = None
        self.catalog.history.return_value = dict(**PILOT,purchases=[])
        self.catalog.customer.return_value = dict(**PILOT,variants=[])
        msg = self.send(RUT)
        self.assertIn('No encontré compras',msg)
        self.assertIn('no tengo sugerencias',msg)
        self.chat.edit(P,mode=service.MANUAL)
        self.assertNotIn(P,self.chat.profiles)
