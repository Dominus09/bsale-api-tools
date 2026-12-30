"""Customer-like requests against an invented, offline catalog and mocked WhatsApp."""
from unittest import TestCase

import order_text
import service
if __package__:
    from . import test_pilot_rut as fixture
else:
    import test_pilot_rut as fixture

P, RUT = fixture.P, fixture.RUT
NAMES = "necesito mistral de litro, mistral de manzana, cristal lata 470, cristal x12 lata, escudo 470, y aceite"
COUNTS = "12, 24, 240, 20, 120, 12 ojo te lo di en unidades"
CASES = """mistral de litro 1 caja
mistral de manzana 2 cajas
cristal lata 470 5 cajas
cristal x 12 lata 10 cajas
escudo 470 10 cajas
aceite 1 caja"""


class OrderedQuoteTests(TestCase):
    send = fixture.OperatorPilotTests.send
    view = fixture.OperatorPilotTests.view
    tearDown = fixture.OperatorPilotTests.tearDown

    def setUp(self):
        fixture.OperatorPilotTests.setUp(self)
        rows = [
            ("MISTRAL 35° 1.0 LT",12), ("MISTRAL 35° 750 CC",12),
            ("MISTRAL NOBEL APPLE 35° 750 CC",6), ("MISTRAL ICE PINEAPPLE 275 CC",12),
            ("MISTRAL 35° 1.0 LT + BEBIDA",1),
            ("MISTRAL APPLE 750 CC + BEBIDA",1),
            ("ESCUDO LATA 470 CC",24),
            ("CRISTAL PACK LATA 470 CC X12",2),
            ("ACEITE EJEMPLO 1 LT",12),
            ("ATUN EN ACEITE EJEMPLO 1 LT",12),
        ] + [(f"ACEITE PRUEBA {i} 900 CC",12) for i in range(8)]
        self.items.extend(dict(self.items[0],name=f"{name} (SEC {sec})",sec=sec,step=sec,
                               id=i,barcode=f"test-{i}") for i,(name,sec) in enumerate(rows,10))
        for item in self.items:
            item.update(stock=1000,price='1000')

    def cart(self):
        return self.chat._session(P)['cart']

    def test_restate_in_cases_while_awaiting_a_variant(self):
        self.send(RUT)
        first = self.send(NAMES)
        self.assertIn("Mistral 35° 1.0 Lt",first)
        self.assertIn("Mistral Nobel Apple",first)
        self.assertNotIn("Pineapple",first)
        self.assertNotIn("Bebida",first)
        self.assertIn("6. Aceite",first)
        result = self.send(COUNTS)
        self.assertIn('Producto 3 de 6',result)
        self.assertIn('240 unidades de Cristal',result)
        self.assertEqual([l['quantity'] for l in self.cart()],[12,24,240,20,120,12])
        self.assertTrue(all(l['unit']=='unit' for l in self.cart()))
        corrected = self.send(CASES)
        self.assertIn('Actualicé los 6 productos',corrected)
        self.assertIn('5 cajas de Cristal',corrected)
        self.assertIn('10 cajas de Escudo',corrected)
        self.assertEqual([l['quantity'] for l in self.cart()],[1,2,5,10,10,1])
        self.assertTrue(all(l['unit']=='box' for l in self.cart()))
        self.assertIn('Producto 4 de 6',self.send('la normal'))
        self.assertIn('Producto 5 de 6',self.send('la de 350 cc'))
        self.assertIn('marca y formato',self.send('normal'))
        quote = self.send('ejemplo de litro')
        self.assertIn('10 cajas de 2 packs (20 packs)',quote)
        self.assertIn('5 cajas de 24 unidades (120 unidades)',quote)
        self.assertIn('10 cajas de 24 unidades (240 unidades)',quote)
        self.assertNotIn('Subtotal',quote)
        self.assertEqual(len(self.cart()),6)
        self.assertIn('¿Quieres',self.send('listo'))
        final = self.send('si dale')
        self.assertEqual(final.count('Subtotal'),6)
        self.assertIn('Total con impuestos $416.000',final)

    def test_units_for_pack_require_confirmation_not_implicit_conversion(self):
        self.send(RUT)
        self.send(NAMES)
        self.send(COUNTS)
        self.send('la normal')
        prompt = self.send('350')
        self.assertIn('20 packs',prompt)
        self.assertIn('240 unidades en total',prompt)
        self.assertNotIn('$',prompt)
        self.assertEqual(self.cart()[3]['quantity'],20)
        self.assertIn('Producto 5 de 6',self.send('sí dale'))
        self.assertEqual(self.cart()[3]['unit'],'pack')
        self.assertEqual([l['quantity'] for l in self.cart()],[12,24,240,20,120,12])
        self.send('normal')
        self.assertIn('20 packs (10 cajas)',self.send('ejemplo 1 litro'))

    def test_sequence_does_not_fill_partial_invalid_or_ambiguous_counts(self):
        self.send(RUT)
        self.send(NAMES)
        pending = self.cart()
        for message in ('12, 24 en unidades','12, 24, 240, 20, 120, 12',
                        '12, 24, 0, 20, 120, 12 en cajas','1,5 cajas',
                        '12, 24, 240, 20, 120, 12, 5 unidades'):
            self.assertIn('6 cantidades',self.send(message))
            self.assertEqual(self.cart(),pending)
        self.send('en cajas: 1, 2, 5, 10, 10, 1')
        self.assertEqual([l['quantity'] for l in self.cart()],[1,2,5,10,10,1])
        self.assertTrue(all(l['unit']=='box' for l in self.cart()))

    def test_adjacent_messages_and_names_before_identification(self):
        self.send(NAMES)
        self.send(COUNTS)
        self.assertIn('Producto 3 de 6',self.send(RUT))
        self.assertEqual(len(self.cart()),6)
        self.send(RUT)
        self.assertIn('Producto 3 de 6',self.send(NAMES,COUNTS))
        self.assertEqual([l['quantity'] for l in self.cart()],[12,24,240,20,120,12])
        self.send(RUT)
        self.send(NAMES)
        self.send(COUNTS,CASES)
        self.assertEqual([l['quantity'] for l in self.cart()],[1,2,5,10,10,1])

    def test_cases_in_one_multiline_message_and_repeated_after_a_choice(self):
        self.send(RUT)
        stream = self.events[P]
        self.time.return_value += 2
        stream.append(dict(id=str(len(stream)),body='!prueba\n'+CASES,
                           ts=self.time.return_value,outgoing=False))
        self.chat.ingest(P)
        self.assertEqual(len(self.cart()),6)
        self.send('la ultra')
        self.assertIn('Producto 4 de 6',self.send(CASES))
        self.assertEqual(len(self.cart()),6)
        self.assertIn('ULTRA',self.cart()[2]['refs'][0][1])
        self.assertEqual(self.view()['mode'],service.AUTO)

    def test_two_items_sharing_a_candidate_remain_separate(self):
        self.items.append(dict(self.items[0],id=89,name='MISTRAL APPLE 1.0 LT (SEC 12)',sec=12,step=12))
        self.send(RUT)
        self.send(NAMES)
        self.assertEqual(len(self.cart()),6)
        self.assertEqual(len(self.cart()[0]['refs']),2)
        self.assertEqual(len(self.cart()[1]['refs']),2)

    def test_volume_and_pack_size_are_never_a_shared_count(self):
        for message in ('12, 24, 240 y 20 cajas de cristal','no quiero 12, 24 en cajas',
                        '12, 20, 3 cajas y 1 unidad','Cristal x12 lata','2,5 cajas','2.5, 3 cajas'):
            self.assertFalse(order_text.series(message))
