"""Synthetic Melinka inventory and list prices. No network or current clock."""
from decimal import localcontext
import unittest

from pricing import basket, preview, price_label, quote


NOW = 1800000000
ITEM = dict(id=8, name="Cristal Clásica Lata 470 cc SEC 24", type="Cerveza", barcode="0001234",
            price="1234.56", stock=50671, sec=24, step=24, stock_at=NOW-60, price_at=NOW-120)


class PricingTests(unittest.TestCase):
    def test_price_reference_in_units_then_cases(self):
        self.assertEqual(price_label(dict(ITEM, price="765")), "$765 por unidad · $18.360 por caja de 24 unidades")
        self.assertEqual(price_label(dict(ITEM, price="765", sec=None)), "$765 por unidad")
        self.assertEqual(price_label(dict(ITEM, price=None)), "")
        with localcontext() as ctx:
            ctx.prec = 4
            self.assertEqual(price_label(ITEM), "$1.235 aprox. por unidad · $29.629 aprox. por caja de 24 unidades")
            self.assertEqual(price_label(dict(ITEM, price="0.25")), "$0,25 por unidad · $6 por caja de 24 unidades")

    def test_show_each_case_size_independently_of_sale_multiple(self):
        oil = dict(ITEM,name="Aceite 900 cc",price="2000",step=6,sec=12)
        self.assertEqual(price_label(oil), "$2.000 por unidad · $24.000 por caja de 12 unidades")
        self.assertIn("por caja de 15 unidades",price_label(dict(oil,sec=15)))
        for text in (preview([(oil,6,"unit")],NOW)["body"],quote(oil,6,"unit",NOW)["body"]):
            self.assertIn("por caja de 12 unidades\n6 unidades",text)
        self.assertEqual(price_label(dict(oil,sec=1,step=1)),
                         "$2.000 por unidad · $2.000 por caja de 1 unidad")
        self.assertNotIn("caja",price_label(dict(oil,sec=None,name="Aceite 900 cc SEC 24")))

    def test_single_preview_shows_prices_before_quantity_and_holds_total(self):
        item = dict(ITEM, price="765", price_at=NOW-86400)
        first = preview([(item, 20, "box")], NOW)
        final = quote(item, 20, "box", NOW)
        self.assertTrue(first["available"])
        for text in (first["body"], final["body"]):
            self.assertIn("$765 por unidad · $18.360 por caja\n20 cajas de 24 unidades (480 unidades)", text)
            self.assertIn("con impuestos", text)
        self.assertNotIn("total", first["body"].lower())
        self.assertNotIn("$367.200", first["body"])
        self.assertNotIn("?", first["body"])
        self.assertIn("Total con impuestos $367.200", final["body"])

    def test_basket_preview_and_confirmation_share_lines_and_round_each_subtotal_once(self):
        second = dict(ITEM, id=2, name="Agua", price="50.5", sec=None, step=1)
        selections = [(ITEM, 20, "box"), (second, 3, "unit")]
        first = preview(selections, NOW)
        final = basket(selections, NOW)
        self.assertEqual(first["lines"], final["lines"])
        self.assertTrue(first["available"])
        for text in (first["body"], final["body"]):
            self.assertIn("$1.235 aprox. por unidad · $29.629 aprox. por caja\n20 cajas", text)
            self.assertIn("2. Agua\n$51 aprox. por unidad\n3 unidades", text)
            self.assertNotIn("50671", text)
        self.assertNotIn("total", first["body"].lower())
        self.assertEqual(first["body"].count("$"), 3)
        self.assertIn("Subtotal $592.589", final["body"])
        self.assertIn("Subtotal $152", final["body"])
        self.assertIn("Total con impuestos $592.741", final["body"])
        self.assertEqual(final["total"], 592741)

    def test_preview_flags_only_unavailable_lines_without_asking_a_question(self):
        good = dict(ITEM, id=2, name="Agua", price="765")
        for changes, reason in [
            ({"price_at": None}, "confirmar el precio"),
            ({"price_at": NOW-86401}, "confirmar el precio"),
            ({"price_at": NOW+1}, "confirmar el precio"),
            ({"stock": 47}, "No hay stock suficiente"),
            ({"stock_at": NOW-7201}, "confirmar la disponibilidad"),
            ({"step": 50}, "múltiplos de 50"),
            ({"sec": None}, "cuántas unidades"),
        ]:
            with self.subTest(changes=changes):
                selections = [(good, 3, "box"), (ITEM | changes, 2, "box")]
                first = preview(selections, NOW)
                final = basket(selections, NOW)
                self.assertEqual(first["lines"], final["lines"])
                self.assertFalse(first["available"])
                self.assertIn("$765 por unidad · $18.360 por caja\n3 cajas de 24 unidades (72 unidades)", first["body"])
                self.assertEqual(first["body"].count("$"), 2)
                self.assertIn(reason, first["body"])
                self.assertNotIn("?", first["body"])
                self.assertNotIn("total", first["body"].lower())
                self.assert_unquoted(final)

    def test_preview_keeps_eight_lines_compact_and_validates_the_same_limits(self):
        selections = [(dict(ITEM, id=i, name=f"Producto {i} lata 470 cc"), 20, "box")
                      for i in range(1, 9)]
        first = preview(selections, NOW)
        self.assertIn("8. Producto 8", first["body"])
        self.assertLess(len(first["body"]), 1750)
        for invalid in ([], [selections[0]] * 2, selections + [(dict(ITEM, id=9), 2, "box")]):
            with self.assertRaises(ValueError):
                preview(invalid, NOW)

    def test_box_multiply_before_rounding_and_show_source_stock_time(self):
        result = quote(ITEM, 20, "box", NOW)
        self.assertEqual(result, dict(body=result["body"], available=True,
                                      total=592589, units=480, checked_at=NOW))
        text = result["body"]
        self.assertNotIn("SEC",text)
        for expected in ("Cristal Clásica Lata 470 cc", "20 cajas de 24 unidades", "480 unidades",
                         "$29.629", "por caja", "Total con impuestos $592.589",
                         "Bodega Central", "15/01 a las 04:59", "no reserva stock"):
            self.assertIn(expected, text)
        self.assertNotIn("50671", text)
        self.assertNotIn("50.671", text)
        self.assertNotIn(ITEM["barcode"], text)

    def test_unit_price_is_already_gross_and_rounding_is_half_up(self):
        unit = dict(ITEM, sec=None, step=1, price="2.50", stock=3)
        result = quote(unit, 1, "unit", NOW)
        self.assertTrue(result["available"])
        self.assertEqual(result["total"], 3)
        self.assertIn("1 unidad\n", result["body"])
        self.assertIn("por unidad", result["body"])
        result = quote(unit, 3, "unit", NOW)
        self.assertEqual((result["total"], result["units"]), (8, 3))
        self.assertEqual(quote(dict(unit, price="0.25"), 3, "unit", NOW)["total"], 1)

    def test_decimal_input_clp_without_implicit_discounts_or_float_conversion(self):
        unit = dict(ITEM, sec=None, step=1, price="500.499999999999999999999999999")
        with localcontext() as ctx:
            ctx.prec = 4
            self.assertEqual(quote(unit, 1, "unit", NOW)["total"], 500)
        unit.update(price="1000", discount=50, wholesale_rate="750")
        result = quote(unit, 9999, "unit", NOW)
        self.assertEqual(result["total"], 9999000)
        self.assertIn("$1.000 por unidad", result["body"])
        self.assertIn("$9.999.000", result["body"])

    def test_actual_sale_multiple_applies_to_units_and_converted_cases(self):
        item = dict(ITEM, step=12, name="Agua pack 6 SEC 8", sec=8, stock=24, price="1500")
        for qty, unit, requested in ((2, "box", 16), (13, "unit", 13)):
            result = quote(item, qty, unit, NOW)
            self.assertEqual(result["units"], requested)
            self.assertIn("múltiplos de 12 unidades", result["body"])
            self.assert_unquoted(result)
        self.assertEqual(quote(item, 3, "box", NOW)["total"], 36000)
        self.assertEqual(quote(item, 12, "unit", NOW)["total"], 18000)

    def test_do_not_assume_size_from_pack_or_sec_in_name(self):
        item = dict(ITEM, name="Agua pack 6 SEC 4", sec=None, step=1)
        result = quote(item, 1, "box", NOW)
        self.assert_unquoted(result)
        self.assertEqual(result["units"], 0)
        self.assertIn("cuántas unidades", result["body"])
        self.assertTrue(quote(item, 1, "unit", NOW)["available"])

    def assert_unquoted(self, result):
        self.assertFalse(result["available"])
        self.assertIsNone(result["total"])
        self.assertNotIn("total", result["body"].lower())
        self.assertNotIn("$", result["body"])

    def test_insufficient_missing_or_unverified_values_show_status_without_total(self):
        for changes, phrase in [
            ({"stock": 0}, "No hay stock suficiente"), ({"stock": 479}, "No hay stock suficiente"),
            ({"stock": None}, "confirmar la disponibilidad"), ({"price": None}, "confirmar el precio"),
            ({"stock": None, "price": None}, "el precio y la disponibilidad"),
            ({"stock_at": None}, "confirmar la disponibilidad"),
            ({"stock_at": NOW + 1}, "confirmar la disponibilidad"),
            ({"stock_at": NOW - 7201}, "confirmar la disponibilidad"),
        ]:
            with self.subTest(changes=changes):
                result = quote(ITEM | changes, 20, "box", NOW)
                self.assert_unquoted(result)
                self.assertEqual(result["units"], 480)
                for expected in ("Cristal Clásica Lata 470 cc", "20 cajas", "Bodega Central", phrase):
                    self.assertIn(expected, result["body"])
                self.assertNotIn("479", result["body"])

    def test_santiago_winter_time_and_exact_stock(self):
        winter = 1782918000
        result = quote(dict(ITEM, stock=24, stock_at=winter, price_at=winter), 1, "box", winter)
        self.assertTrue(result["available"])
        self.assertIn("01/07 a las 11:00", result["body"])

    def test_invalid_inputs_raise_instead_of_changing_requested_amount(self):
        for qty in (None, 0, -1, True, 1.0, "2", 10000):
            with self.subTest(qty=qty), self.assertRaises(ValueError):
                quote(ITEM, qty, "box", NOW)
        for unit in ("caja", "units", "pack", None, False):
            with self.subTest(unit=unit), self.assertRaises(ValueError):
                quote(ITEM, 1, unit, NOW)
        for changes in ({"step": 0}, {"step": True}, {"sec": 0}, {"sec": 2.5}, {"stock": -1},
                        {"stock": False}, {"stock_at": "yesterday"}, {"price": "Infinity"},
                        {"price": "0"}, {"price": "NaN"}, {"price": "1,2"}, {"price": 10.5},
                        {"price": "-2"}, {"name": " "}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                quote(ITEM | changes, 1, "box", NOW)
        with self.assertRaises(ValueError):
            quote(ITEM, 1, "box", False)
