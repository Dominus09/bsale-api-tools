"""End-to-end pilot with synthetic invoice lines, no real sends and no paid requests."""
import json
from unittest import TestCase

import checkout
import service
from catalog import CatalogError

if __package__:
    from . import test_conversation as flow
else:
    import test_conversation as flow

P, OTHER, RUT = flow.P, flow.OTHER, flow.RUT
HISTORY = dict(verified=True,purchases=[
    dict(date='2026-12-15',items=[dict(name='BEBIDA AZUL LATA 350 (SEC 24)',quantity='72')]),
    dict(date='2026-12-10',items=[dict(name='JUGO PACK X 6 (SEC 4)',quantity='12')]),
    dict(date='2026-12-01',items=[dict(name='AGUA MINERAL 1 L',quantity='48')])])


class RealAndDemoTests(TestCase):
    send = flow.WhatsAppV3.send
    view = flow.WhatsAppV3.view

    def setUp(self):
        flow.WhatsAppV3.setUp(self)
        self.catalog.history.return_value = HISTORY
        self.catalog.customer.return_value = dict(verified=True,variants=[])

    def test_verified_whatsapp_sees_three_dates_or_just_the_latest_without_model(self):
        self.assertIn('RUT',self.send('historial de pedidos'))
        self.catalog.history.assert_not_called()
        message = self.send(RUT)
        self.assertIn('15/12/2026',message)
        self.assertIn('Bebida Azul lata 350 · 72 unidades',message)
        self.assertIn('Jugo pack x6 · 12 packs',message)
        self.assertIn('01/12/2026',message)
        self.assertNotIn('$',message)
        latest = self.send('qué compré la última vez?')
        self.assertIn('15/12/2026',latest)
        self.assertNotIn('01/12/2026',latest)
        self.assertEqual(self.catalog.history.call_count,2)
        self.catalog.history.assert_called_with('12345678-5',P)
        dump = ' '.join(self.db.raw.iterdump())
        for raw in (RUT,'12345678-5'):
            self.assertNotIn(raw,dump)
        for value in ('BEBIDA AZUL','2026-12-15','12345678'):
            self.assertNotIn(value,json.dumps(self.chat._session(P)))
        self.post.assert_not_called()
        self.model.assert_not_called()

    def test_verified_history_cannot_cross_phones_ruts_or_revocations(self):
        self.catalog.customer.return_value = dict(verified=True,variants=[3])
        self.send(RUT)
        self.assertIn('15/12/2026',self.send('historial'))
        self.assertIn('RUT',self.send('historial',phone=OTHER))
        self.catalog.customer.return_value = dict(verified=False,variants=[])
        self.assertNotIn('15/12',self.send(RUT,phone=OTHER))
        self.assertNotIn('15/12',self.send('historial',phone=OTHER))
        self.catalog.history.assert_called_once()
        self.catalog.history.return_value=dict(verified=False,purchases=[])
        revoked = self.send('historial')
        self.assertNotIn('15/12',revoked)
        self.assertNotIn(P,self.chat.profiles)
        self.assertNotIn('Escudo',self.send('sugerencias'))
        self.assertNotIn('15/12',self.send('10.000.013-k'))
        self.assertNotIn('15/12',self.send('historial'))
        self.assertEqual(self.catalog.history.call_count,2)
        self.model.assert_not_called()
        self.post.assert_not_called()

    def test_demo_never_reads_real_history_and_never_drops_cart(self):
        self.send(RUT)
        self.send('demo')
        self.assertNotIn(P,self.chat.profiles)
        self.send('2 cajas de Cristal clásica 470')
        self.send('listo')
        shown = self.send('historial')
        self.assertEqual(shown.count('Demo · Compras ficticias'),1)
        self.assertIn('144 unidades',shown)
        self.assertIn('8 packs',shown)
        self.assertNotIn('Bebida Azul',shown)
        self.assertIn('Total con impuestos $33.648',self.send('si dale'))
        self.send('salir')
        self.assertIn('RUT',self.send('historial'))
        self.catalog.history.assert_not_called()
        self.model.assert_not_called()
        self.post.assert_not_called()

    def test_cart_activity_does_not_extend_the_identification_window(self):
        self.send(RUT)
        self.time.return_value += checkout.TTL-10
        self.send('2 cajas de Cristal clásica 470')
        self.time.return_value += 12
        self.assertIn('venció',self.send('historial'))
        self.catalog.history.assert_not_called()
        self.assertNotIn(P,self.chat.profiles)
        self.assertIn('Total con impuestos $33.648',self.send('total'))

    def test_manual_and_reset_clear_identity(self):
        self.send(RUT)
        self.chat.edit(P,mode=service.MANUAL)
        self.assertNotIn(P,self.chat.profiles)
        self.chat.edit(P,mode=service.AUTO)
        self.assertIn('RUT',self.send('historial'))
        self.send(RUT)
        self.send('cambiar rut')
        self.assertNotIn(P,self.chat.profiles)
        self.assertIn('RUT',self.send('historial'))

    def test_failed_read_keeps_cart_and_denies_history_without_ai(self):
        self.catalog.history.side_effect = CatalogError('private')
        self.send(RUT)
        self.send('2 cajas de Cristal clásica 470')
        message = self.send('historial')
        self.assertNotIn('private',message)
        self.assertIn('no está disponible',message)
        self.assertIn('Total con impuestos $33.648',self.send('total'))
        self.model.assert_not_called()
        self.post.assert_not_called()

    def test_natural_confirmation_rechecks_three_lines_and_is_free(self):
        self.items[4].update(name='ESCUDO LATA 470 CC (SEC 24)')
        for vid,name in [(7,'MAKI'),(8,'MICHELADA MERKEN')]:
            self.items.append(dict(self.items[0],id=vid,name=f'ESCUDO {name} LATA 470 CC (SEC 24)'))
        self.post.side_effect = [flow.SECOND_RESULT,flow.MORE_RESULT]
        self.send(RUT)
        self.send(flow.SECOND)
        choices = self.send(flow.MORE)
        self.assertIn('4. Escudo Michelada',choices)
        self.assertNotIn('Subtotal',self.send('1'))
        before = self.catalog.load.call_count
        self.assertIn('¿Quieres',self.send('listo'))
        calls = self.chat.usage()['calls']
        result = self.send('si dale')
        self.assertEqual(result.count('Subtotal'),3)
        self.assertIn('Total con impuestos $324.360',result)
        self.assertEqual(self.chat.usage()['calls'],calls)
        self.assertEqual(self.catalog.load.call_count,before+1)
        self.catalog.load.assert_called_with(fresh=True)
        self.model.assert_not_called()

    def test_unseen_changes_or_mixed_yes_never_approve_a_total(self):
        self.send(RUT)
        self.send('2 cajas de Cristal clásica 470')
        self.assertIn('¿Quieres',self.send('listo','sí dale'))
        self.assertNotIn('Total con impuestos',self.send('sí, pero espera'))
        self.assertNotIn('Total con impuestos',self.send('no todavía'))
        self.assertNotIn('Total con impuestos',self.send('ya dale'))
        self.items[0]['price']='800'
        self.assertIn('actualizaron',self.send('sí dale'))
        self.assertIn('Total con impuestos $38.400',self.send('dale nomás'))
        self.model.assert_not_called()
        self.post.assert_not_called()
