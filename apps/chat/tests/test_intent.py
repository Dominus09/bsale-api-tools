"""Only unambiguous product/count pairs may reach the quote matcher."""
import unittest

from intent import Request, parse


class IntentTests(unittest.TestCase):
    def test_quantity_before_and_after_product(self):
        for text in (
            'hola quiero 20 cajas de cristal 470 porfa',
            'Hola, ¿me puedes cotizar veinte cajas de Cristal 470 ml? Gracias.',
            '¡Buenas tardes! Cotízame 20cajas de CRISTAL 470CC, por favor.',
            'precio de Cristal 470 cc, 20 cajas',
            'Cristal 470 ml x 20 cajas',
            'precio Cristal 470 x 20 cajas para Melinka',
            'Cristal 470, necesito 20 cjs',
            '20 cajas de Cristal 470',
        ):
            with self.subTest(text=text):
                self.assertEqual(parse(text), Request('cristal 470', 20, 'box'))

    def test_preserves_product_and_format(self):
        cases = [
            ('cotiza 2 cajas de Cristal clásica lata 470 cc',
             Request('cristal clasica lata 470', 2, 'box')),
            ('¿Me cotizas dos cajas de cervezas clásicas en latas de 470 ml?',
             Request('cerveza clasica lata 470', 2, 'box')),
            ('¿Cuánto vale la caja de Escudo Silver?', Request('escudo silver', 1, 'box')),
            ('valor por unidad de Cristal lata 350cc', Request('cristal lata 350', 1, 'unit')),
            ('Cristal 470 cc 3 unidades', Request('cristal 470', 3, 'unit')),
            ('cotiza 3 un Cristal 470', Request('cristal 470', 3, 'unit')),
            ('precio 6 latas de cerveza sin alcohol 330ml', Request('lata cerveza sin alcohol 330', 6, 'unit')),
            ('Necesito 2 botellas de Coca-Cola sin azúcar 1,5 lt',
             Request('botella coca cola sin azucar 1500', 2, 'unit')),
            ('precio y stock de Peña 2L no retornable', Request('peña 2000 no retornable', None, None)),
            ('Hola, ¿tienen stock de cerveza Ámbar?', Request('cerveza ambar', None, None)),
            ('precio Cristal 470', Request('cristal 470', None, None)),
            ('precio Cristal 470 ml caja', Request('cristal 470', None, 'box')),
            ('tienen stock de cajas de Cristal 470 cc', Request('cristal 470', None, 'box')),
        ]
        for text, expected in cases:
            with self.subTest(text=text):
                self.assertEqual(parse(text), expected)

    def test_multiple_or_ambiguous_products_require_clarification(self):
        for text in (
            'cotiza 2 cajas de Cristal y 3 de Escudo', 'precio Cristal o Escudo',
            'precio Cristal, Escudo', 'precio Cristal + Escudo', 'precio Cristal / Escudo',
            'precio Cristal 470 Escudo 350', '2 cajas de Cristal 3 unidades de Escudo',
            'cotiza 2 cajas de Cristal\nEscudo', 'cotiza 2 cajas de Cristal; 3 de Escudo',
            'cotiza 2 cajas de 24 latas de Cristal', 'cotiza 2 cajas de Cristal también Escudo',
            '¿Me cotizas?', 'precio 470 ml', 'precio de 2 cajas',
        ):
            with self.subTest(text=text):
                self.assertEqual(parse(text), Request('', None, None))

    def test_unsupported_counts_and_negatives_are_never_rounded_or_guessed(self):
        for order in (
            '0 cajas', '1,5 cajas', '2.5 cajas', '1.000 cajas', '3/4 de caja', '½ caja',
            '-2 cajas', 'entre 2 y 3 cajas', '2-4 cajas', '2 o 3 cajas', '2 cajas y media',
            '1 pack', '2 paquetes', '3 docenas', '1 pallet', '2 kilos', '2 x 6', '1 par',
            '.5 cajas', '2kg', '3packs',
            'veintidós cajas', '1 caja, mejor 2', 'no quiero 2 cajas', 'cancela 2 cajas',
            '99999999999999999 cajas', 'dos cajas no más', 'media caja',
        ):
            with self.subTest(order=order):
                self.assertEqual(parse('cotiza ' + order + ' de Cristal'), Request('', None, None))

    def test_non_sales_messages_do_not_request_quotes(self):
        for text in ('', 'Hola', 'Gracias!', '¿Cuándo despachan a Melinka?',
                     'Quiero hablar con una persona', 'Necesito ayuda',
                     '¿Cuánto vale el despacho a Melinka?', 'Tengo una consulta',
                     '¿Tienen horario de atención?', 'Quiero saber cuándo vienen',
                     'Necesito la factura de 2 cajas de Cristal', 'opción 2'):
            with self.subTest(text=text):
                self.assertIsNone(parse(text))
