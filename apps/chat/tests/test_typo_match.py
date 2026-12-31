"""Only a unique, fully grounded transposition can repair a product term."""
from unittest import TestCase

import erp
import order_text

if __package__:
    from . import test_order_sequence as flow
    from . import test_packs as fixture
else:
    import test_order_sequence as flow
    import test_packs as fixture


class TranspositionTests(TestCase):
    def search(self, query, items=None):
        return {r['id'] for r in erp.matches(items or fixture.ITEMS,query,assisted=True)}

    def test_typo_preserves_requested_sale_quantities_and_all_pack_options(self):
        oil = dict(fixture.LOOSE, id=21, name='ACEITE SMARTPRICE 900 CC (SEC 12)',
                   barcode='test-oil',type='Aceite',sec=12)
        items = [oil, *fixture.ITEMS]
        requests = order_text.extract('2 cajas de aceite y 10 pack de crsital')
        lines = [erp._pending_line(dict(items=items),request) for request in requests]
        self.assertEqual([(l['quantity'],l['unit']) for l in lines],[(2,'box'),(10,'pack')])
        self.assertEqual(lines[0]['refs'],[erp._ref(oil)])
        self.assertEqual({ref[0] for ref in lines[1]['refs']},{4,5,7})
        self.assertEqual(self.search('smarptrice 900',items),{21})

    def test_format_and_numeric_constraints_are_never_relaxed(self):
        self.assertEqual(self.search('crsital pack x12 lata 350'),{7})
        self.assertEqual(self.search('crsital pack x6 lata 350'),{4})
        self.assertEqual(self.search('crsital 470'),{1,2})
        self.assertEqual(self.search('crsital normal 470'),{1})
        self.assertEqual(self.search('crsital pack x12'),{5,7})
        for text in ('crsital pack x21','crsital pack x12 305','crsital 407',
                     'crsital 470 350','crsital ut lara','crsital pack x6 x12',
                     'crsital ultar 470','cristal paks 470','crsital 470 botella',
                     'crist 470','crystall','00070'):
            with self.subTest(text=text):
                self.assertEqual(self.search(text),set())
        self.assertEqual(erp.matches(fixture.ITEMS,'crsital 470'),[])

    def test_known_word_is_never_substituted_even_in_a_different_format(self):
        known = dict(fixture.LOOSE,id=22,name='CRSITAL LATA 470 CC (SEC 24)',stock=0)
        items = [*fixture.ITEMS,known]
        self.assertEqual(self.search('crsital lata 470',items),{22})
        self.assertEqual(self.search('crsital pack x12 350',items),set())

    def test_multiple_possible_brands_do_not_trigger_a_guess(self):
        ambiguous = dict(fixture.LOOSE,id=23,name='CSRITAL 470 CC',stock=0)
        for items in ([ambiguous,*fixture.ITEMS],[*fixture.ITEMS,ambiguous]):
            self.assertEqual(self.search('crsital 470',items),set())
            self.assertEqual(self.search('crsital pack x12 350',items),set())

    def test_out_of_stock_variants_cannot_be_hidden_by_typo_correction(self):
        items = [dict(row,stock=0) if row['id']==5 else row for row in fixture.ITEMS]
        self.assertEqual(self.search("crsital pack x12",items),{5,7})
        item = dict(fixture.PACK,name='CRISTAL PACK X12 LATA 350 + REGALO')
        self.assertEqual(self.search('crsital pack x12 350',[item]),set())
        partial = dict(name='Cristal lata 470 cc',type='',barcode='x',id=1)
        self.assertEqual(self.search('crsital 470',[partial]),set())

    def test_format_answers_select_only_unique_packs_in_the_open_menu(self):
        refs = erp._choices(erp.matches(fixture.ITEMS,'crsital pack',assisted=True))
        for text in ('x12 lata 350','pack x 12 de 350 cc','los packs ×12 latas de 350 ml porfa'):
            index = erp._choice(refs,text)
            self.assertIsNotNone(index,text)
            self.assertEqual(refs[index][0],7)
        self.assertEqual(refs[erp._choice(refs,'x6')][0],4)
        for text in ('x12','x6 lata 470','x12 botella 350','x2 lata 350',
                     '10 packs x12 lata 350','x12 350 y x6','x12 lata 0350'):
            self.assertIsNone(erp._choice(refs,text),text)
        self.assertIsNone(erp._choice([erp._ref(fixture.ITEMS[5])],'x12 lata 350'))
        wrong = dict(fixture.PACK,name="CRISTAL PACK LATA 350 GR X 12 UNID (SEC 2)")
        self.assertIsNone(erp._choice([erp._ref(wrong)],'x12 lata 350 cc'))


class TypoReplayTests(TestCase):
    send = flow.OrderedQuoteTests.send
    cart = flow.OrderedQuoteTests.cart
    tearDown = flow.OrderedQuoteTests.tearDown  # No model, API or usage.

    def setUp(self):
        flow.OrderedQuoteTests.setUp(self)
        oils = [row for row in self.items if row['name'].startswith('ACEITE ')]
        for row,name in zip(oils,('SMARTPRICE','BONANZA MARAVILLA')):
            row.update(name=f'ACEITE {name} 900 CC (SEC 12)',type='Aceite')
        for row in oils[2:]:
            row['stock'] = 0
        self.send(flow.RUT)

    def test_brand_then_pack_size_preserves_the_two_lines_without_ai(self):
        reply = self.send('2 cajas de aceite y 10 pack de crsital')
        self.assertIn('1. Aceite Smartprice',reply)
        chosen = self.send('1')
        self.assertIn('2 cajas de Aceite Smartprice',chosen)
        self.assertIn('10 packs de Cristal',chosen)
        self.assertNotIn('crsital',chosen.casefold())
        self.assertNotIn('10 packs de cristal pack',chosen.casefold())
        pending = self.cart()
        self.assertEqual([(r['quantity'],r['unit']) for r in pending],[(2,'box'),(10,'pack')])
        self.assertEqual(len(pending[1]['refs']),3)
        for answer in ('x12','350','los packs de 350','x12 botella 350'):
            self.assertIn('10 packs de Cristal',self.send(answer))
            self.assertEqual(self.cart(),pending)
        preview = self.send('x12 lata 350')
        self.assertIn('2 cajas de 12 unidades',preview)
        self.assertIn('10 packs (5 cajas)',preview)
        self.assertNotIn('Subtotal',preview)
        self.assertEqual(self.cart()[1]['refs'],[erp._ref(self.items[3])])
        self.send('listo')
        self.assertIn('Total con impuestos $34.000',self.send('sí dale'))
