"""Local extraction from customer messages, without model or catalogue access."""
import unittest
from intent import Request
from order_text import extract


class OrderTextTests(unittest.TestCase):
    def test_partial_request_then_explicit_mixed_order(self):
        self.assertEqual(extract('necesito cristal de 470 y cristal pack x12'), [
            Request('cristal 470', None, None), Request('cristal pack x12', None, 'pack')])
        self.assertEqual(extract('10 cajas cristal 470 y 10 packs de cristal x 12 lata 350'), [
            Request('cristal 470', 10, 'box'), Request('cristal pack x12 lata 350', 10, 'pack')])

    def test_counts_only_for_pending_products(self):
        self.assertEqual(extract('10 cajas y 10 packs'), [
            Request('', 10, 'box'), Request('', 10, 'pack')])
        self.assertEqual(extract('5 cajas de escudo'), [Request('escudo', 5, 'box')])
        self.assertEqual(extract('agrégame 5 cajas de Escudo'), [Request('escudo', 5, 'box')])

    def test_sizes_are_never_quantities(self):
        self.assertEqual(extract('10 packs de cristal 350 x12'), [
            Request('cristal pack x12 350', 10, 'pack')])
        self.assertEqual(extract('Cristal 470 pack x12'), [
            Request('cristal pack x12 470', None, 'pack')])
        self.assertEqual(extract('cristal pack x 12 latas de 350 cc'), [
            Request('cristal pack x12 lata 350', None, 'pack')])
        self.assertEqual(extract('¡Hola! Necesito 10cjs de Cristal 470cc y diez pks '
                                 'de Cristal x12 latas 350 ml, porfa'), [
            Request('cristal 470', 10, 'box'), Request('cristal pack x12 lata 350', 10, 'pack')])
        self.assertEqual(extract('2 cajas de bebida 1,5 L + 10packs de Cristal x12'), [
            Request('bebida 1500', 2, 'box'), Request('cristal pack x12', 10, 'pack')])

    def test_never_drop_an_unsafe_line_or_invent_a_quantity(self):
        for invalid in ('-2 packs de Cristal', '.5 packs de Cristal', '1,5 packs de Cristal',
                        '3.5 packs de Cristal', '0 packs de Cristal', '10000 packs de Cristal',
                        'no quiero 5 packs de Cristal', 'quita dos packs de Cristal',
                        '2 packs de Cristal x12 x6', '1 pack de Cristal x 12 o 24', '2 x 12 packs de Cristal',
                        '2 packs de Cristal 5 cajas de Escudo', 'tres de Escudo',
                        '3 de Escudo', '5 cajas', '2 pallets de Escudo', '2 cajas de Cristal o Escudo'):
            with self.subTest(invalid=invalid):
                self.assertIsNone(extract('1 caja de Cristal 470 y ' + invalid))
        self.assertIsNone(extract('.5 packs de Cristal'))
        self.assertIsNone(extract('2 cajas de Cristal y'))
        self.assertIsNone(extract(' y '.join(['1 caja de cerveza'] * 9)))

    def test_unrelated_messages_and_identifiers(self):
        for text in ('Hola', '¿Cuándo despachan?', '¿Qué puedes recomendarme de mi pedido anterior?',
                     '¿Tienen horario de atención?', 'necesito saber cuando vienen',
                     'Quiero 2 packs de Cristal, mi RUT es 12.345.678-5', '1', 'sí', 'listo'):
            with self.subTest(text=text):
                self.assertIsNone(extract(text))
