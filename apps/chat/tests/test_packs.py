"""Pack sizes, order quantities and case sizes are independent ERP fields."""
from types import SimpleNamespace
import unittest

import erp
import pricing


NOW = 1800000000
PACK = dict(id=7, name="CRISTAL PACK LATA 350 CC X 12 UNID (SEC 2)", type="Cerveza",
            barcode="00007", sec=2, step=2, price="8000", stock=10,
            price_at=NOW, stock_at=NOW)
LOOSE = dict(PACK, id=1, name="CRISTAL LATA 470 CC (SEC 24)", barcode="00001",
             sec=24, step=24, price="765", stock=240)
ITEMS = [
    LOOSE, dict(LOOSE, id=2, name="CRISTAL ULTRA LATA 470 CC (SEC 24)"),
    dict(LOOSE, id=3, name="CRISTAL LATA 350 CC (SEC 24)"),
    dict(PACK, id=4, name="PACK CRISTAL LATA X 6 UNID 350 CC (SEC 12)"),
    dict(PACK, id=5, name="CRISTAL PACK LATA 470 CC X12 (SEC 2)"),
    dict(PACK, id=6, name="CRISTAL LATA 350 CC X12 (SEC 2)"),
    PACK,
]


class CommercialPacks(unittest.TestCase):
    def search(self, query):
        return [row["id"] for row in erp.matches(ITEMS, query, assisted=True)]

    def test_retail_count_and_volume_both_match(self):
        for key in ("cristal pack x12 lata 350", "cristal packs x 12 lata 350",
                    "cristal pack ×12 350ml", "cristal x 12 lata 350 cc",
                    "cristal pack x12unid 350", "cristal pack x12 unidades 350"):
            with self.subTest(key=key):
                self.assertEqual(self.search(key), [7])
        self.assertEqual(set(self.search("cristal pack x12")), {5, 7})
        self.assertEqual(self.search("cristal pack x6 350"), [4])
        self.assertEqual(self.search("cristal pack x2 350"), [])
        self.assertEqual(self.search("cristal pack x12 x6 350"), [])
        self.assertEqual(self.search("cristal lata 350"), [3])
        self.assertEqual(self.search("cristal 470"), [1, 2])
        self.assertEqual(self.search("cristal normal 470"), [1])
        self.assertEqual(erp._choice(erp._choices(ITEMS[:2]), "la normal nomás"), 0)
        self.assertEqual(pricing.pack_size(PACK), 12)
        self.assertIsNone(pricing.pack_size(LOOSE))

    def test_selling_unit_limits_candidates_independently_of_query(self):
        for query in ("cristal lata 350", "cristal x 12 lata 350"):
            result = erp._pending_line(dict(items=[LOOSE, ITEMS[2], PACK]),
                                       SimpleNamespace(query=query, unit="pack", quantity=10))
            self.assertEqual(result, dict(refs=[erp._ref(PACK)], quantity=10, unit="pack"))
        for loose in [LOOSE, ITEMS[5]]:
            with self.assertRaises(ValueError):
                pricing.quote(loose, 10, "pack", NOW)

    def test_pack_price_uses_sellable_packs_for_stock_and_totals(self):
        rows = [(LOOSE, 10, "box"), (PACK, 10, "pack")]
        first = pricing.preview(rows, NOW)
        self.assertEqual([r["units"] for r in first["lines"]], [240, 10])
        self.assertIn("$8.000 por pack · $16.000 por caja de 2 packs de 12 unidades\n10 packs (5 cajas)", first["body"])
        self.assertIn("Cristal pack lata 350 cc x12", first["body"])
        self.assertNotIn("Subtotal", first["body"])
        self.assertNotIn("SEC", first["body"])
        self.assertEqual(pricing.price_label(PACK), "$8.000 por pack · $16.000 por caja de 2 packs de 12 unidades")
        final = pricing.basket(rows, NOW)
        self.assertEqual(final["total"], 263600)
        self.assertIn("Subtotal $80.000", final["body"])
        self.assertIn("Total con impuestos $263.600", final["body"])
        for qty, unit in ((10, "pack"), (5, "box"), (10, "unit")):
            line = pricing.quote(PACK, qty, unit, NOW)
            self.assertEqual((line["units"], line["total"]), (10, 80000))

    def test_pack_contents_never_change_box_prices_or_billed_units(self):
        item = dict(PACK, step=1)
        body = pricing.quote(item, 2, "box", NOW)["body"]
        self.assertIn("$8.000 por pack de 12 unidades · $16.000 por caja",body)
        self.assertIn("2 cajas de 2 packs (4 packs)",body)
        self.assertIn("Total con impuestos $32.000",body)
        self.assertIn("por caja de 2 packs de 12 unidades",pricing.quote(item,1,"pack",NOW)["body"])
        for name in ("Pack Cristal 350 cc", "Pack x12 o x6"):
            self.assertEqual(pricing.price_label(dict(item,name=name)),
                             "$8.000 por pack · $16.000 por caja de 2 packs")
        self.assertEqual(pricing.case_contents(dict(item,sec=1)),"1 pack de 12 unidades")

    def test_unknown_case_size_is_never_inferred_from_inner_size(self):
        item = dict(PACK, sec=None)
        self.assertFalse(pricing.quote(item, 1, "box", NOW)["available"])
        result = pricing.quote(item, 10, "pack", NOW)
        self.assertEqual(result["total"], 80000)
        self.assertNotIn("caja", result["body"])

    def test_multiples_stock_and_price_are_revalidated_in_pack_units(self):
        for qty, changes, reason in ((9, {}, "múltiplos de 2 packs"),
                                     (10, dict(stock=9), "stock suficiente"),
                                     (10, dict(price_at=NOW-86401), "confirmar el precio"),
                                     (10, dict(stock_at=NOW-7201), "confirmar la disponibilidad")):
            with self.subTest(qty=qty, changes=changes):
                result = pricing.basket([(LOOSE, 10, "box"), (PACK | changes, qty, "pack")], NOW)
                self.assertFalse(result["available"])
                self.assertIsNone(result["total"])
                self.assertNotIn("Subtotal", result["body"])
                self.assertIn(reason, result["body"])
