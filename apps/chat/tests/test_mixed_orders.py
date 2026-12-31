"""A customer can select a displayed SKU, give its amount and add other products."""
import unittest

import order_text
import intent

if __package__:
    from . import test_order_sequence as flow
else:
    import test_order_sequence as flow


SPOKEN = ('dame el smartprice necesito 5 cajas, y súmame cristal de 470 lata '
          '10’cajas y 5 pack de cristal x12 lata chica')
LIST = 'aceite Smartprice 5 cajas\n\nCristal 470 lata 10 cajas\nCristal pack x12 lata 350 5 packs'


class MixedOrders(unittest.TestCase):
    send = flow.OrderedQuoteTests.send
    view = flow.OrderedQuoteTests.view
    cart = flow.OrderedQuoteTests.cart
    tearDown = flow.OrderedQuoteTests.tearDown

    def setUp(self):
        flow.OrderedQuoteTests.setUp(self)
        self.oil = next(r for r in self.items if r['name'].startswith('ACEITE '))
        self.oil.update(name='ACEITE SMARTPRICE 900 CC (SEC 12)',type='Aceite')
        for row in self.items:
            if row['name'].startswith('ACEITE PRUEBA'):
                row['stock']=0
        self.send(flow.RUT)

    def open_menu(self):
        menu = self.send('necesito cotizar aceite')
        self.assertIn('Smartprice',menu)
        self.assertIn('por caja de 12 unidades',menu)

    def check_rows(self):
        lines = self.cart()[-3:]
        self.assertEqual([(r['quantity'],r['unit']) for r in lines],[(5,'box'),(10,'box'),(5,'pack')])
        self.assertEqual([r[0] for r in lines[0]['refs']],[self.oil['id']])
        self.assertIn(1,[r[0] for r in lines[1]['refs']])
        self.assertEqual(lines[2]['refs'][0][0],4)

    def test_choose_and_append_in_the_same_turn_then_restate(self):
        self.open_menu()
        reply=self.send(SPOKEN)
        self.check_rows()
        self.assertIn('Smartprice',reply)
        self.assertIn('la normal y los packs de 350',reply)
        self.assertIn('caja de 24 unidades',reply)
        self.assertIn('Cada caja trae 2 packs de 12 unidades',reply)
        self.assertEqual([r[0] for r in self.cart()[2]['refs']],[4,17])
        self.assertEqual(len(self.cart()),3)
        self.send(LIST)
        self.check_rows()
        self.assertEqual(len(self.cart()),3)
        self.assertEqual(len(self.cart()[2]['refs']),1)
        self.assertNotIn('Total con impuestos',self.send('la normal'))
        self.assertEqual(self.cart()[2]['quantity'],5)

    def test_blank_line_and_trailing_packs_as_first_reply(self):
        self.open_menu()
        self.send(LIST)
        self.check_rows()
        self.assertEqual(len(self.cart()),3)
        self.assertEqual(len(self.cart()[2]['refs']),1)

    def test_short_format_needs_its_own_confirmation(self):
        self.open_menu()
        self.send(SPOKEN)
        answer = self.send('la normal')
        self.assertLess(answer.index('350 cc'),answer.rindex('470 cc'))
        self.assertEqual(len(self.cart()[2]['refs']),2)
        self.send('350')
        self.check_rows()
        self.assertEqual(len(self.cart()[2]['refs']),1)
        self.assertNotIn('Total con impuestos',self.send('total'))

    def test_named_and_numbered_choices_with_amounts_preserve_other_lines(self):
        for choice in ('5 cajas de smartprice','dame el smartprice, necesito 5 cajas',
                       '5 cajas de la opción 1','la 1, 5 cajas','la opción 1 5 cajas'):
            with self.subTest(choice=choice):
                self.send(flow.RUT)
                self.send('2 cajas de Escudo Silver 470')
                before = self.cart()[0]
                self.open_menu()
                self.send(choice+' y 1 caja de Mistral 750')
                self.assertEqual(len(self.cart()),3)
                self.assertEqual(self.cart()[0],before)
                self.assertEqual(self.cart()[1]['refs'][0][0],self.oil['id'])
                self.assertEqual(self.cart()[1]['quantity'],5)

    def test_price_change_rechecks_menu_and_keeps_new_lines_pending(self):
        self.open_menu()
        self.oil['price']='1120'
        answer=self.send(SPOKEN)
        self.assertIn('Cambió el precio',answer)
        self.assertEqual(len(self.cart()),3)
        self.assertEqual(self.view()['checkout']['stage'],'select')
        self.assertIn('$1.120',answer)
        self.send('1')
        self.check_rows()

    def test_ambiguous_brand_does_not_assume_size(self):
        self.items.append(dict(self.oil,id=222,name='ACEITE SMARTPRICE 1 LT (SEC 12)',barcode='oil-b'))
        self.open_menu()
        answer=self.send(SPOKEN)
        self.assertIn('900 cc',answer)
        self.assertIn('1 Lt',answer)
        self.assertEqual(len(self.cart()),3)
        self.send('900')
        self.check_rows()

    def test_trailing_quantities_and_decimal_guards(self):
        self.assertEqual(order_text.extract(LIST),[
            intent.Request('aceite smartprice',5,'box'),intent.Request('cristal lata 470',10,'box'),
            intent.Request('cristal pack x12 lata 350',5,'pack')])
        for wrong in ('0 packs','-5 packs','1,5 packs','10000 packs','5 packs de otra marca',
                      '5 packs 12 cajas','5’5 packs'):
            self.assertIsNone(order_text.extract(LIST.replace('5 packs',wrong)),wrong)
        self.assertIsNone(order_text.extract('2 packs de Cristal x12 lata 350 5 packs'))

    def test_visible_price_precedes_an_unlisted_similar_variant(self):
        self.items.append(dict(self.oil,id=230,name='ACEITE SMARTPRICE VEGETAL 900 CC (SEC 12)',
                               barcode='oil-other',stock=0))
        self.items[3]['name'] = 'CRISTAL PACK X 12 UNID LATA 350 CC (SEC 2)'
        next(r for r in self.items if r['id']==17)['name']='PACK CRISTAL LATA 470 CC X 12 UNID (SEC 2)'
        self.open_menu()
        self.items[-1]['stock']=1000
        self.send(SPOKEN)
        self.check_rows()
        self.send(LIST)
        self.check_rows()
        self.assertEqual(len(self.cart()),3)

    def test_multiple_choices_from_one_menu_do_not_pick_other_categories(self):
        self.items.append(dict(self.oil,id=231,name='ACEITE BONANZA MARAVILLA 900 CC (SEC 12)',barcode='b1'))
        self.items.append(dict(self.oil,id=232,name='ATUN BONANZA 150 GR (SEC 12)',barcode='b2',type='Atún'))
        for message in ('dame el smartprice necesito 5 cajas y 2 cajas de bonanza',
                        'la 1, 5 cajas y 2 cajas de la opción 2'):
            with self.subTest(message=message):
                self.send(flow.RUT)
                self.open_menu()
                self.send(message)
                self.assertEqual([r['refs'][0][0] for r in self.cart()],[self.oil['id'],231])
                self.assertEqual([r['quantity'] for r in self.cart()],[5,2])

    def test_stale_menu_never_selects_unseen_alternative(self):
        self.items.append(dict(self.oil,id=230,name='ACEITE SMARTPRICE VEGETAL 900 CC (SEC 12)',
                               barcode='oil-other',stock=0))
        self.open_menu()
        self.items[-1]['stock']=1000
        self.items.remove(self.oil)
        reply=self.send(SPOKEN)
        self.assertNotIn('Total con impuestos',reply)
        self.assertEqual(len(self.cart()),1)
        self.assertFalse(self.cart()[0]['refs'])

    def pack_review(self):
        self.open_menu()
        self.send(SPOKEN)
        self.send(LIST)
        return self.send('la normal')

    def test_even_pack_step_requests_explicit_choice_then_requotes_the_whole_cart(self):
        answer = self.pack_review()
        self.assertIn('4 packs (2 cajas) o 6 packs (3 cajas)',answer)
        self.assertIn('múltiplos de 2 packs',answer)
        self.check_rows()
        before = self.cart()
        for text in ('sí dale','total','-6 packs','4,5 packs','6?','0','10000 packs'):
            with self.subTest(text=text):
                self.assertNotIn('Total con impuestos',self.send(text))
                self.assertEqual(self.cart(),before)
        preview = self.send('dale seis packs porfa')
        self.assertIn('6 packs (3 cajas)',preview)
        self.assertNotIn('Subtotal',preview)
        self.assertEqual(self.cart()[:2],before[:2])
        self.assertIn('total',self.send('listo'))
        total = self.send('si dale')
        self.assertEqual(total.count('Subtotal'),3)
        self.assertIn('Total con impuestos $306.000',total)

    def test_one_pack_step_accepts_five_even_if_a_case_contains_two(self):
        self.items[3]['step']=1
        answer = self.pack_review()
        self.assertIn('5 packs',answer)
        self.assertNotIn('múltiplos',answer)
        self.check_rows()
        self.assertIn('Total con impuestos $305.000',self.send('total'))

    def test_pack_options_recheck_price_and_stock_before_applying_a_number(self):
        self.pack_review()
        self.items[3]['price']='1130'
        answer = self.send('6')
        self.assertIn('$1.130 por pack',answer)
        self.check_rows()
        self.items[3]['stock']=4
        answer = self.send('6 packs')
        self.assertIn('4 packs (2 cajas)',answer)
        self.assertNotIn('6 packs',answer)
        self.check_rows()
        self.assertIn('4 packs (2 cajas)',self.send('4'))
        self.assertEqual(self.cart()[2]['quantity'],4)
        self.assertIn('Total con impuestos $304.520',self.send('total'))

    def test_no_neighbouring_packs_offered_with_stale_inventory(self):
        self.items[3]['stock_at']=1
        answer = self.pack_review()
        self.assertIn('No pude confirmar',answer)
        self.assertNotIn('4 packs',answer)
        self.assertNotIn('6 packs',answer)
        self.assertNotIn('$',answer)
        self.assertNotIn('Subtotal',self.send('4'))
        self.check_rows()
        self.send('quitar 3')
        self.assertEqual(len(self.cart()),2)

    def test_two_answers_from_the_same_message_can_be_out_of_order(self):
        for phrase in ("la normal y los packs de 350", "el pack de 350 y la normal po",
                       "la clásica, y el pack de 350 cc porfa"):
            with self.subTest(phrase=phrase):
                self.send(flow.RUT)
                self.open_menu()
                self.send(SPOKEN)
                reply = self.send(phrase)
                self.assertIn("4 packs (2 cajas) o 6 packs (3 cajas)",reply)
                self.assertEqual([r["refs"][0][0] for r in self.cart()],[self.oil["id"],1,4])
                self.check_rows()

    def test_inconsistent_clarifications_do_not_coerce_a_choice(self):
        self.open_menu()
        self.send(SPOKEN)
        before = self.cart()
        for phrase in ("la normal y la ultra", "la normal y 1", "¿la normal y los packs de 350?"):
            with self.subTest(phrase=phrase):
                self.send(phrase)
                self.assertEqual(before,self.cart())

    def test_compares_only_at_requested_quantity_then_confirms_before_adding(self):
        self.items.append(dict(self.oil,id=231,name='ACEITE BONANZA MARAVILLA 900 CC (SEC 12)',
                               price='900',stock=48,barcode='b1'))
        self.open_menu()
        answer = self.send('dame el más barato, 5 cajas y 2 cajas de Mistral 750')
        self.assertIn('Menor precio',answer)
        self.assertIn('Smartprice',answer)
        self.assertNotIn('Bonanza',answer)
        self.assertEqual([r['quantity'] for r in self.cart()],[5,2])
        self.assertNotEqual(len(self.cart()[0]['refs']),1)
        self.send('1')
        self.assertEqual(self.cart()[0]['refs'][0][0],self.oil['id'])

    def test_split_brand_preserves_menu_and_other_items(self):
        self.open_menu()
        self.send(SPOKEN.replace('smartprice','smart price'))
        self.check_rows()
