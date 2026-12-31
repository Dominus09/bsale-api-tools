"""Local WhatsApp parsing. All names are examples and no live data is used."""
from unittest import TestCase

from intent import Request
from order_text import colloquial, extract, series


class LocalLanguageTests(TestCase):
    def test_informal_case_request_keeps_order_and_variant(self):
        for text in ('wena, me das 2 cajitas de cristal 470 y una de escudo 470 porfa',
                     '¡Wenaaa! ¿Cómo estai? Me cotizai dos cj. de Cristal 470 c.c. y una de Escudo 470 po',
                     'Hola buenas tardes, anótame 2cjs de Cristal 470cc, y una de Escudo 470, xfa',
                     'Me podís mandar 2 cajitas de cristal 470 y también una de escudo 470 porfi'):
            with self.subTest(text=text):
                self.assertTrue(colloquial(text))
                self.assertEqual(extract(text), [Request('cristal 470',2,'box'),Request('escudo 470',1,'box')])

    def test_named_items_keep_their_own_unit_and_container(self):
        text = ('Me anotai 2cj de Cristal clásica 470cc, 6 latitas de Escudo Silver 470 mls '
                'y además 12 bot. de Coca-Cola 1,5 ltr. porfa')
        self.assertEqual(extract(text), [Request('cristal clasica 470',2,'box'),
                                        Request('lata escudo silver 470',6,'unit'),
                                        Request('botella coca cola 1500',12,'unit')])
        self.assertEqual(extract('Wena, me mandai 3uds de aceite 900 cc y 12u de agua de litro y medio?'),
                         [Request('aceite 900',3,'unit'),Request('agua 1500',12,'unit')])

    def test_numbered_lines_pack_sizes_and_decimal_volumes(self):
        text = ('Hola, me cotizas lo siguiente:\n'
                '1. 2 cajitas de jugo 1,5 lt,\n'
                '2. 10 pks de Cristal x 12 lata 350 cc\n'
                '3. Cristal x12 lata 470 ml 2 cjs.\nMuchas gracias!')
        self.assertEqual(extract(text), [Request('jugo 1500',2,'box'),
                                         Request('cristal pack x12 lata 350',10,'pack'),
                                         Request('cristal pack x12 lata 470',2,'box')])
        self.assertIsNone(extract(text.replace('2. 10','5. 10')))

    def test_only_one_explicit_shared_unit_can_fill_missing_counts(self):
        self.assertEqual(series('en cajitas: 1, 2 y 3 porfi'), [Request('',n,'box') for n in [1,2,3]])
        self.assertEqual(series('12, 24 y 6 unds'), [Request('',n,'unit') for n in [12,24,6]])
        for text in ('1,5 cajitas','en cj: 2, 3 uds','12, 6 cajas y 2 packs','0, 2 cjas'):
            self.assertFalse(series(text))

    def test_explicit_sack_count_and_flour_weight(self):
        for message in ('2 sacos de harina Mariposa de 25 kilos', 'dos sacos de harina mariposa 25 kg',
                        'Wena, me dai dos sacos de harina Mariposa de 25kg porfa'):
            with self.subTest(message=message):
                self.assertTrue(colloquial(message))
                self.assertEqual(extract(message),[Request('harina mariposa 25 kg',2,'unit')])
        self.assertEqual(extract('Un saco harina Mariposa 25kg y dos cajitas de bebida de litro y medio'),
                         [Request('harina mariposa 25 kg',1,'unit'),Request('bebida 1500',2,'box')])

    def test_reject_weight_sales_and_missing_or_imprecise_formats(self):
        for message in ('dos sacos de harina', 'dos sacos de arroz 25 kg','25 kilos de harina Mariposa',
                        'un saco de harina 1,5 kg','medio saco de harina 25 kg','1.5 sacos de harina 25kg',
                        'cero sacos de harina 25kg','10000 sacos harina 25kg','dos sacos harina 10 o 25 kg',
                        'no quiero dos sacos de harina 25kg', '2 sacos de harina 25kg 2 cajas de aceite'):
            with self.subTest(message=message):
                self.assertIsNone(extract(message))
                self.assertIsNone(extract('2 cajitas de bebida 1,5 L y '+message))

    def test_no_silent_omissions_or_unanchored_box_counts(self):
        for text in ('4 bot. de agua y una de bebida', '2 latitas de bebida y una de agua',
                     'dos cajitas de agua y 3 de jugo', 'dos cajitas de agua y una de 350cc',
                     'dos cajitas de agua y una de esas', 'dos cajitas de agua y una de Cristal x12',
                     'una de Escudo 470', '2 cajitas de agua y una de jugo o bebida',
                     'Wena, no quiero 2 cajitas de aceite', 'Hola .5 cajitas de bebida',
                     'Hola 1,5 cajitas de agua', '2 cj. de agua y -3 cajitas de jugo',
                     '2 cj de agua y 0 bot. de jugo', '2 cj. de agua y 2 cajas de',
                     'me cotizai 2 cajitas de bebida y', '2 cajitas de jugo, mi rut es 12.345.678-5'):
            with self.subTest(text=text):
                self.assertIsNone(extract(text))
