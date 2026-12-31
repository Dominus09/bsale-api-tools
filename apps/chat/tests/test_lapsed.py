"""Compare observable invoice dates, without inferring lost customers or stock."""
from copy import deepcopy
from unittest import TestCase
import json

import erp
import restock
from catalog import CatalogError

if __package__:
    from . import test_customer_care as care
else:
    import test_customer_care as care


QUESTION = 'que productos he dejado de comprar?'


class MissedDates(TestCase):
    setUp = care.CareTests.setUp
    tearDown = care.CareTests.tearDown
    send = care.CareTests.send
    cart = care.CareTests.cart

    def compare(self, invoices=None, **changes):
        state = dict(verified=True, cart=[], favorites=[111,121,122]) | changes
        days, missing = restock.lapsed(self.invoices if invoices is None else invoices,state)
        return days, restock.price_lapsed(self.catalog.load.return_value,missing)

    def test_billed_products_remain_visible_if_not_quotable(self):
        self.send(care.RUT)
        for failure in (False,True):
            self.by_id[123].update(stock=0)
            if failure:
                self.catalog.load.side_effect = CatalogError('unavailable')
            reply = self.send(QUESTION)
            self.assertIn('Vital S/Gas Desechable 1.6 Lt',reply)
            self.assertIn('09/10/2026',reply)
            self.assertNotIn('600 cc',reply)
            self.assertNotIn('$',reply)
            self.assertNotIn('suggestions',self.chat._session(care.P))
            self.assertEqual(self.cart(),[])

    def test_ordinary_phrasing_not_favorites_or_orders(self):
        for text in (QUESTION, 'que dejé de pedir', 'q productos ya no compro?',
                     'Muéstrame los productos que no pedí la última vez',
                     '¿Me puedes decir qué compraba antes y ya no?',
                     '¿Qué cosas no compré en mi última compra?',
                     '¿Hay algún producto que no haya repetido?', 'Qué ya no les compro',
                     'Qué te pedía antes que ahora no pido', 'qué dejé de comprarte',
                     'Oye, ¿cuáles productos no he vuelto a pedir?'):
            self.assertEqual(restock.request(' '.join(erp._tokens(text))), 'lapsed', text)
        self.assertEqual(restock.request('que productos compro siempre'), 'review')
        self.assertEqual(restock.request('que me falta reponer'), 'review')
        for text in ('no quiero comprar', '¿qué ya no?', 'agrega lo que no compre y 4 cajas de agua',
                     'no compre 5 packs', 'que deje de comprar y suma dos cajas'):
            self.assertIsNone(restock.request(' '.join(erp._tokens(text))), text)

    def test_every_invoice_on_last_purchase_day_counts(self):
        # The first item recurs, another is on the second invoice that day.
        older = self.invoices[2]
        older['items'].append(deepcopy(self.invoices[1]['items'][0]))
        old_item = older['items'][1]
        old_item['name'] = '  ' + old_item['name'].lower().replace(' ', '  ') + ' '
        older['items'].append(deepcopy(old_item))
        for invoices in (self.invoices, list(reversed(self.invoices))):
            scope, reasons = self.compare(invoices)
            self.assertEqual(scope, ('16/10/2026','09/10/2026'))
            self.assertEqual(list(reasons), [123])
            self.assertIn('09/10', reasons[123])

    def test_only_latest_three_invoices_and_prefer_repeat_dates(self):
        self.invoices[1]['date'] = '2026-10-12'
        self.invoices[1]['items'].append(deepcopy(self.invoices[2]['items'][1]))
        self.invoices.append(dict(date='2026-10-01',items=[
            dict(name=self.by_id[122]['name'],quantity='500')]))
        scope, reasons = self.compare()
        self.assertEqual(scope,('16/10/2026','12/10/2026','09/10/2026'))
        self.assertEqual(list(reasons),[123,112])
        self.assertIn('12/10',reasons[123])

    def test_unverified_demo_and_insufficient_evidence_give_no_suggestions(self):
        for args in (dict(verified=False),dict(verified=None),dict(demo=True)):
            self.assertEqual(self.compare(**args),((),{}))
        self.assertEqual(self.compare([]),((),{}))
        self.assertEqual(self.compare(self.invoices[:2]),(('16/10/2026',),{}))
        self.assertEqual(list(self.compare(verified=False,pilot=True)[1]),[123])

    def test_unavailable_ambiguous_and_pending_items_are_not_suggested(self):
        row = self.by_id[123]
        original = row.copy()
        for changes in (dict(stock=5),dict(stock_at=1),dict(price=None),dict(price_at=1),
                        dict(step=7),dict(stock=None)):
            row.update(original | changes)
            self.assertEqual(self.compare()[1],{}, changes)
        row.update(original)
        refs = [erp._ref(row),erp._ref(self.by_id[121])]
        self.assertEqual(self.compare(cart=[dict(refs=refs)])[1],{})
        self.assertEqual(self.compare(cart=[dict(refs=refs[:1])])[1],{})
        self.items.append(dict(row,id=999,stock=0))
        self.assertEqual(self.compare()[1],{})

    def test_history_then_lapsed_then_selection_preserves_the_cart(self):
        self.send(care.RUT)
        self.send('qué compré la última vez?')
        body = self.send(QUESTION)
        self.assertIn('Vital S/Gas Desechable 1.6 Lt', body)
        self.assertNotIn('600 cc', body)
        self.assertNotIn('Coca Cola', body)
        self.assertIn('$1.000 por unidad', body)
        self.assertNotIn('2026',json.dumps(self.chat._session(care.P)))
        self.assertEqual(self.cart(),[])
        self.send('2 cajas de la opción 1')
        self.assertEqual(self.cart()[0]['refs'][0][0],123)
        before = self.cart()
        self.assertNotIn('Vital S/Gas Desechable 1.6 Lt', self.send(QUESTION))
        self.assertEqual(before,self.cart())

    def test_history_authorization_is_rechecked_and_no_favorite_fallback(self):
        self.send(care.RUT)
        self.invoices.pop()
        body = self.send(QUESTION)
        self.assertNotIn('Coca Cola', body)
        self.assertNotIn('$', body)
        self.catalog.history.return_value = dict(verified=False,purchases=[])
        self.assertNotIn('$',self.send(QUESTION))
        self.assertNotIn(care.P,self.chat.profiles)

    def test_before_identification_asks_for_rut_first(self):
        self.assertIn('RUT', self.send(QUESTION))
        self.catalog.history.assert_not_called()
        self.catalog.customer.return_value = dict(verified=False,variants=[])
        self.assertNotIn('$', self.send(care.RUT))
        self.catalog.history.assert_not_called()

    def test_verified_rut_resumes_the_original_question_without_favorites(self):
        self.assertIn('RUT', self.send('qué productos dejé de pedir?'))
        self.catalog.history.assert_not_called()
        body = self.send(care.RUT)
        self.assertIn('Vital S/Gas Desechable 1.6 Lt',body)
        self.assertNotIn('600 cc',body)
        self.assertNotIn('Coca Cola',body)
        self.assertEqual(self.cart(),[])
