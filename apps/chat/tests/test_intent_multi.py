"""Local extraction of complete multi-product requests, without access to the ERP."""
import unittest

from intent import Request, parse_many


class MultiIntentTests(unittest.TestCase):
    def test_whatsapp_mixed_separators_and_accents(self):
        expected = [Request('cristal 470', 20, 'box'), Request('escudo silver 470', 5, 'box')]
        for sep in (' y ', ' + ', '; ', ', ', ', y ', '\n', '\r\n', ',\n', ' más '):
            with self.subTest(separator=sep):
                self.assertEqual(parse_many(
                    'Hola, necesito cotizar 20 cajas de Cristal 470' + sep +
                    '5 cajas de Escudo Silver 470 porfa'), expected)
        self.assertEqual(parse_many(
            '¡Buenos días! ¿Me cotizas veinte cajas de Cristal 470cc y cinco cjs de Escudo Silver 470 ml?'),
            expected)

    def test_decimal_litres_units_word_counts_and_product_first(self):
        self.assertEqual(parse_many(
            'Dos cajas de Coca-Cola sin azúcar 1,5 L + 3 botellas de Agua 0.5L; '
            'Cristal clásica lata 470cc x 2 cajas y 6 unidades de Sidra 750 ml'), [
                Request('coca cola sin azucar 1500', 2, 'box'),
                Request('botella agua 500', 3, 'unit'),
                Request('cristal clasica lata 470', 2, 'box'),
                Request('sidra 750', 6, 'unit'),
            ])

    def test_numbered_lists_and_multiline_bullets(self):
        for first, second in (('1.', '2.'), ('1)', '2)'), ('1.-', '2.-'), ('•', '•'), ('-', '-')):
            with self.subTest(markers=(first,second)):
                self.assertEqual(parse_many(
                    f'Hola, me cotizas lo siguiente:\n{first} 2 cajas de Escudo 470 cc\n'
                    f'{second} 1 caja de Cristal Ultra 470ml\nGracias!'), [
                        Request('escudo 470', 2, 'box'), Request('cristal ultra 470', 1, 'box')])

    def test_incomplete_or_unsafe_list_is_never_partially_quoted(self):
        for text in (
            'cotiza Cristal y Escudo',
            '2 cajas de Cristal 470 y 3 de Corona',
            '2 cajas de Cristal; Escudo; 2 cajas de Corona',
            '1 caja de Escudo + 1,5 cajas de bebida',
            '2 cajas de Corona y 1 caja de Cristal y',
            '1 caja de Cristal y - 5 cajas de Escudo',
            '.5 cajas de bebida y 2 cajas de jugo',
            '1 caja de Cristal y 3 packs de Escudo',
            '2 cajas de Cristal y 0 cajas de Escudo',
            '1 caja de Cristal y 10000 cajas de Escudo',
            'no quiero 2 cajas de Cristal y 5 cajas de Corona',
            '2 cajas de Cristal o 5 cajas de Corona',
            '2 cajas de Cristal 5 cajas de Corona',
            '1. 3 cajas de Cristal\n3. 2 cajas de Corona',
            '2 cajas de Cristal y 3 cajas',
            '1 caja de Cristal y 3 cajas de Escudo y 2 latas de cerveza también otro producto',
        ):
            with self.subTest(text=text):
                self.assertEqual(parse_many(text), [])

    def test_limit_inclusive_eight_preserves_order(self):
        labels = ['uno', 'dos', 'tres', 'cuatro', 'cinco', 'seis', 'siete', 'ocho', 'nueve']
        lines = [f'{i} cajas de producto {word}' for i,word in enumerate(labels,1)]
        self.assertEqual(parse_many('; '.join(lines[:8])), [
            Request('producto ' + word,i,'box') for i,word in enumerate(labels[:8],1)])
        self.assertEqual(parse_many('; '.join(lines)), [])

    def test_single_item_and_unrelated_messages_use_existing_route(self):
        for text in (
            'Hola, ¿cuándo despachan a Melinka?', 'Precio y stock de Cristal 470',
            'Hola, necesito una caja de Cristal 470 cc, por favor.',
            'Precio de Cristal 470 cc, 20 cajas', '1', 'opción 2',
            '¿Tienen horario de atención y despacho?', 'Quiero una factura y un vendedor',
            '2 cajas de Cristal 470', '¿Cuánto vale el envío de 2 cajas de Cristal?',
        ):
            with self.subTest(text=text):
                self.assertIsNone(parse_many(text))
