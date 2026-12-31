"""Fictitious, in-memory quotations. No live catalog, model or messaging."""
from copy import deepcopy
from unittest import TestCase

from cart_edits import parse_edit
if __package__:
    from . import test_checkout as fixture
else:
    import test_checkout as fixture


def item(i,name,n,unit):
    return dict(refs=[[i,name,12,'sku-%s'%i]],query='consulta',quantity=n,unit=unit)


class CartEditsTests(TestCase):
    def setUp(self):
        self.state = dict(stage='add',verified=False,cart=[
            item(1,'CRISTAL LATA 470 CC (SEC 24)',10,'box'),
            item(2,'CRISTAL PACK X12 LATA 350 CC (SEC 2)',20,'pack'),
            item(3,'ESCUDO LATA 470 CC (SEC 24)',5,'box'),
            item(4,'ACEITE EJEMPLO 1 LT (SEC 12)',12,'unit'),
            item(5,'MISTRAL NOBEL APPLE 750 CC (SEC 6)',2,'box'),
        ])

    def apply(self,text):
        before = deepcopy(self.state)
        result = parse_edit(text,self.state)
        self.assertEqual(before,self.state,text)
        return result

    def check_change(self,text,line,count,unit):
        expected = deepcopy(self.state['cart'])
        expected[line-1].update(quantity=count,unit=unit)
        actual = self.apply(text)
        self.assertEqual(actual,expected,text)
        self.assertIsNot(actual,self.state['cart'])
        self.assertIsNot(actual[line-1],self.state['cart'][line-1])

    def test_explicit_edits_keep_all_other_products_and_selected_formats(self):
        for phrase in ('Súmale dos cajas a la Cristal 470 po', '2 cajas más de cristal clásica',
                       'sube la primera a 12 cajas', 'mejor que sean 12 cajas de cristal 470'):
            self.check_change(phrase,1,12,'box')
        self.check_change('súmale 2 packs a la cristal',2,22,'pack')
        self.check_change('réstale dos packs a la cristal x12',2,18,'pack')
        self.check_change('mejor que sean 6 packs',2,6,'pack')
        self.check_change('agrégame otra caja de escudo',3,6,'box')
        self.check_change('no, mejor déjame 4 cajas de Escudo porfa',3,4,'box')
        self.check_change('de la escudo mejor 2 cajas',3,2,'box')
        self.check_change('baja la escudo a 2 cajas',3,2,'box')
        self.check_change('quítale dos cajas a la Escudo',3,3,'box')
        self.check_change('cámbiame el aceite a 24 unidades',4,24,'unit')
        self.check_change('deja el producto 4 en 2 cajas',4,2,'box')
        self.check_change('súmale 1 cj a la de manzana por favor',5,3,'box')

    def test_remove_only_the_specified_line(self):
        for phrase,i in [('saca la primera línea',1),('saca la cristal 470',1),
                         ('borra el pack de cristal',2),('saca la cristal x 12',2),
                         ('ya no necesito Escudo',3),('sácame del pedido el aceite',4),
                         ('no quiero el aceite',4),('sácame el último',5)]:
            expected = self.state['cart'].copy()
            expected.pop(i-1)
            self.assertEqual(self.apply(phrase),expected,phrase)
        self.state['cart'] = self.state['cart'][3:4]
        self.assertEqual(self.apply('quita el aceite'),[])

    def test_ambiguous_brand_does_not_choose_the_first_or_the_last_format(self):
        for text in ['saca cristal','deja la cristal en 6 cajas','mejor que sean 3 cajas']:
            reply = self.apply(text)
            self.assertIsInstance(reply,str,text)
            self.assertIn('1. Cristal',reply)
        reply = self.apply('elimina la cristal')
        self.assertIn('2. Cristal',reply)
        self.assertNotIn('3. Escudo',reply)

    def test_no_guesses_or_partial_edits(self):
        for text in ['no saques el aceite','no me quites la Escudo','no quiero 12 unidades de aceite',
                     'si hay stock súmale dos cajas a la escudo','saca la escudo y el aceite',
                     'saca la escudo y suma 2 cajas de la cristal 470','saca el aceite?',
                     'sácalo','quita todos','baja el aceite a 2','súmale 2 cajas al aceite',
                     'resta 12 unidades de aceite','réstale 15 unidades al aceite',
                     'baja a 0 cajas la escudo','suma -2 cajas a la escudo','deja 1,5 cajas de escudo',
                     'cambia el producto 1 a dos packs porfa','déjame en 2 cajas',
                     'cambia la escudo por cerveza','quita la 4 y la 5','baja el producto 9 a 1 caja',
                     'sube la escudo a 10000 cajas','súmale 9999 cajas a la escudo',
                     'quita la escudo menos una caja','elimina la cristal x12 o la escudo',
                     'no quiero 12 latas de cristal','saca 350 latas de cristal',
                     'saca la cristal menos la normal','súmale 1 caja al producto 91']:
            self.assertIsInstance(self.apply(text),str,text)

    def test_no_collision_with_existing_commands_or_new_products(self):
        for text in ['producto 2: 9 packs','cambia 1 a 3 cajas','quitar 3','quita el producto 1',
                     'saca el total','sácame la cuenta','listo','sí dale','no','mejor no',
                     '2 cajas de Cristal', 'que marcas tienes?', '1','la normal',
                     'la normal nomás y agrégame 5 cajas de escudo',
                     'agrega 1 caja de Cristal Ultra 470','agrega 1 caja de Agua y 2 de Cola',
                     'agrega 3 cajas de la opción 2','no quiero hablar con vendedor']:
            self.assertIsNone(self.apply(text),text)
        self.assertIsNone(parse_edit('agrega 2 cajas de Escudo',dict(cart=[])))

    def test_long_quotations_and_first_five_possible_matches(self):
        self.state['cart'] = [item(i,f'ACEITE PRUEBA {i} 900 CC',12,'unit') for i in range(1,91)]
        self.check_change('déjame el producto 90 en 24 unidades',90,24,'unit')
        self.check_change('suma 12 unidades al producto 12',12,24,'unit')
        self.assertEqual(self.apply('borra la línea 90'),self.state['cart'][:-1])
        self.assertIsNone(self.apply('quitar 45'))
        self.assertIsInstance(self.apply('saca la de 12'),str)
        self.assertIsInstance(self.apply('réstale al producto 91 una unidad'),str)
        reply = self.apply('saca el aceite')
        self.assertIn('85 coincidencias más',reply)
        self.assertLess(len(reply),700)

    def test_unresolved_items_remain_unresolved(self):
        self.state.update(stage='select',pos=3)
        line = self.state['cart'][3]
        line.update(refs=[],narrow=True,query='aceite')
        self.check_change('sube el aceite a 24 unidades',4,24,'unit')
        line.update(quantity=None,unit=None)
        self.assertIsInstance(self.apply('súmale 12 unidades al aceite'),str)


class CartEditFlowTests(TestCase):
    setUp = fixture.CheckoutTests.setUp
    send = fixture.CheckoutTests.send
    view = fixture.CheckoutTests.view

    def test_end_to_end_recompute_after_each_explicit_change(self):
        self.send(fixture.RUT)
        self.send('2 cajas de Cristal clásica 470 y 5 cajas de Escudo Silver 470')
        self.assertIn('6 cajas',self.send('súmale una caja a la Escudo'))
        self.assertIn('3 cajas',self.send('deja la Cristal en 3 cajas'))
        self.assertIn('4 cajas',self.send('réstale dos cajas a la Escudo'))
        self.send('no me saques la Cristal')
        self.assertEqual(self.view()['checkout']['count'],2)
        self.assertNotIn('Subtotal',self.send('saca la Escudo'))
        self.assertEqual(self.view()['checkout']['count'],1)
        self.assertIn('¿Quieres',self.send('listo'))
        total = self.send('sí dale')
        self.assertIn('Total con impuestos $50.472',total)
        self.assertNotIn('Escudo',total)
        self.assertEqual(self.chat.usage()['calls'],0)
        self.model.assert_not_called()
