"""Personal recommendations use only the authorized local invoice snapshot."""
from copy import deepcopy
from unittest import TestCase

import erp
import restock


NOW = 1800000000


class RankedOffers(TestCase):
    def setUp(self):
        self.rows = {}
        for vid, label, size in (
            (1,'CRISTAL LATA 470 CC',24),
            (2,'CRISTAL PACK X12 LATA 350 CC',2),
            (3,'ACEITE SMARTPRICE 900 CC',12),
            (4,'ATUN EN ACEITE',12),
            (5,'VITAL S/GAS 600 CC',12),
            (6,'COCA COLA ZERO 1.5 LT',6),
            (7,'MISTRAL NOBEL APPLE 35° 750 CC',6),
            (8,'MISTRAL + BEBIDA',1),
            (9,'MARCA DE EJEMPLO 470 CC',24),
            (10,'WATTS PIÑA 1.5 LT',6),
            (11,'HEINEKEN SIN ALCOHOL LATA 350 CC',24),
        ):
            self.rows[vid] = dict(id=vid,name=f'{label} (SEC {size})',barcode=f'test-{vid}',
                                  type='Ejemplo',price='1000',stock=1000,sec=size,step=size,
                                  stock_at=NOW,price_at=NOW)
        self.rows[9]['type'] = 'CERVEZAS'
        self.data = dict(items=list(self.rows.values()),checked_at=NOW)
        self.state = dict(verified=True,cart=[])

    def bill(self,day,*pairs):
        return dict(date=f'2026-09-{day:02d}',items=[
            dict(name=self.rows[vid]['name'],quantity=str(n)) for vid,n in pairs])

    def offers(self,*invoices,**options):
        return restock.ranked_offers(self.data,invoices,self.state,**options)

    def test_group_whole_day_and_sum_only_that_day_without_counting_cans_as_packs(self):
        bills = [self.bill(1,(1,12),(2,10)), self.bill(7,(1,24),(2,2),(2,2)),
                 self.bill(7,(2,2),(3,60)), self.bill(2,(2,20),(4,12))]
        offers = self.offers(*bills)
        self.assertEqual(list(offers),[2,4,1,3])
        self.assertIn('2 fechas distintas',offers[2])
        self.assertIn('6 packs',offers[2])
        self.assertNotIn('72',offers[2])
        self.assertIn('24 unidades',offers[1])
        self.assertNotIn('fechas',offers[1])
        self.assertIn('No figura',offers[4])
        self.assertNotIn('No figura',offers[3])
        self.assertEqual(offers,self.offers(*reversed(bills)))

    def test_repeated_omissions_outrank_occasional_large_quantities(self):
        bills = [self.bill(14,(1,24),(3,999)), self.bill(7,(1,24),(2,2),(4,12)),
                 self.bill(1,(2,2))]
        self.assertEqual(list(self.offers(*bills)),[2,1,4,3])
        why = self.offers(*bills)[2]
        self.assertIn('2 fechas',why)
        self.assertIn('No figura',why)
        self.assertNotIn('quedaste sin',why)

    def test_rejects_unauthorized_profiles_and_never_uses_mock_purchases(self):
        bill = self.bill(1,(1,24))
        for flags in ({},{'verified':False},{'verified':1},{'pilot':'true'},
                      {'verified':True,'demo':True},{'pilot':True,'demo':True}):
            self.state = dict(cart=[],**flags)
            self.assertEqual(self.offers(bill),{})
        self.state = dict(cart=[],verified=False,pilot=True)
        self.assertEqual(list(self.offers(bill)),[1])

    def test_category_and_product_filters_do_not_expand_into_unrelated_items(self):
        bill = self.bill(1,*[(vid,12) for vid in self.rows])
        for focus, expected in (
            ('cervezas',[1,2,9,11]), ('chelas de 470',[1,9]), ('Cristal x12',[2]),
            ('cerveza 350 ml',[2,11]), ('aceites',[3]), ('bebidas',[6]), ('aguas',[5]),
            ('agua sin gas',[5]), ('licores',[7]), ('Mistral de manzana',[7]),
            ('coca cola 1,5 litros',[6]), ('coca normal',[]), ('vita',[]), ('pasta',[]),
            ('jugos',[10]), ('jugo de piña',[10]), ('copete',[1,2,7,9]),
            ('cristal normal',[1]), ('de la',[]),
        ):
            with self.subTest(focus=focus):
                self.assertEqual(list(self.offers(bill,focus=focus)),expected)
                prices = [vid for vid,row in self.rows.items() if restock.matches_focus(row,focus)]
                self.assertEqual(prices,expected)

    def test_verified_favorites_can_outlive_three_invoices_without_inventing_quantities(self):
        bills = [self.bill(9,(3,12),(1,24)),self.bill(3,(3,12),(5,6))]
        self.state.update(favorites=[1,10])
        offers = self.offers(*bills)
        self.assertEqual(list(offers),[3,10,1,5])
        self.assertIn('habitual',offers[10])
        self.assertNotIn('unidades',offers[10])
        self.assertIn('24 unidades',offers[1])
        self.assertEqual(list(self.offers(*bills,focus='jugos')),[10])
        self.assertNotIn('factura',self.offers()[10])

    def test_explicit_soft_drink_category_never_counts_as_copete(self):
        self.rows[9].update(type='Bebidas no alcohólicas')
        self.assertFalse(restock.matches_focus(self.rows[9],'copete'))
        self.assertTrue(restock.matches_focus(self.rows[9],'bebidas'))

    def test_cart_pending_alternatives_and_visible_offers_are_not_suggested_again(self):
        bill = self.bill(1,(1,12),(2,4),(3,12),(4,1))
        self.state.update(cart=[dict(refs=[erp._ref(self.rows[1]),erp._ref(self.rows[2])])])
        before = deepcopy((self.state,self.data,bill))
        self.assertEqual(list(self.offers(bill,exclude={3})),[4])
        self.assertEqual(before,(self.state,self.data,bill))

    def test_ambiguous_variant_even_if_out_of_stock_or_excluded_and_sec_sensitive(self):
        bill = self.bill(1,(1,24),(2,6))
        duplicate = dict(self.rows[1],id=20,stock=0,name='cristal   lata 470 cc (sec 24)')
        self.data['items'].append(duplicate)
        self.rows[2].update(name='CRISTAL PACK X12 LATA 350 CC (SEC 4)',sec=4)
        self.assertEqual(self.offers(bill,exclude={20}),{})

    def test_stale_price_insufficient_case_stock_and_incompatible_multiple(self):
        bill = self.bill(1,(1,24))
        for change in (dict(price_at=NOW-86401),dict(stock_at=NOW-7201),dict(price=None),
                       dict(stock=None),dict(stock=23),dict(step=5),dict(sec=None,step=99999)):
            with self.subTest(change=change):
                self.data['items']=[dict(self.rows[1],**change)]
                self.assertEqual(self.offers(bill),{})

    def test_fractional_line_is_not_rounded_into_fictitious_units(self):
        reason = self.offers(self.bill(1,(3,'1.50')))[3]
        self.assertNotIn('unidad',reason)
        self.assertIn('compra',reason)
