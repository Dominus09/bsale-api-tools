"""The customer's entire turn must agree with the closing decision."""
import unittest

from closing import classify


class ClosingTests(unittest.TestCase):
    def assert_decision(self, decision, messages):
        for text in messages:
            with self.subTest(text=text):
                self.assertEqual(classify(text), decision)

    def test_confirm_pending_total_in_chilean_spanish(self):
        self.assert_decision('confirm', [
            'si dale', '  Sí,   dale  ', '¡Sí dale porfa!', 'sí, dale nomás',
            '¡Sí, por favor!', 'si gracias', 'si quiero', 'SI\u0301, DALE',
            'Ya dale', 'dale', 'dale nomás', 'dale poh', 'yaa, bueno',
            'obvio', 'obvio que sí', 'obvio, dale', 'sipo', 'si po dale',
            'yap', 'siii', 'sí porfa', 'si dale por favor, gracias', 'ok',
            'bueno', 'calcula', 'calcúlalo', 'de acuerdo', 'por supuesto',
            'dale dale', '👍', '👍🏾', 'sí dale 👌', 'dale ✅',
        ])

    def test_finish_only_prompts_for_total(self):
        self.assert_decision('finish', [
            'listo', 'lista', 'ya listo', '¡Terminé!', 'eso es todo', 'sería todo',
            'nada más', 'no más', 'eso sería', 'finalizar', 'terminar', 'eso nomás',
            'sería eso', 'eso sería todo', 'hasta ahí', 'listo gracias',
        ])

    def test_request_total_directly(self):
        self.assert_decision('total', [
            'total', 'total final', 'subtotal', 'dame el total', 'dame el total final',
            'cuánto es', 'cuanto es el total', 'cuánto es en total', 'cuánto sería',
            'cuánto sería en total', 'el total', 'si el total', 'quiero el total',
            'total porfa', 'total por favor', 'sí el total final', 'ver total',
            'calcular total', 'sí, dale con el total', '¿Cuánto me sale todo?',
            'mándame el total final con impuestos porfa', '¿Me das el total?',
        ])

    def test_decline_does_not_clear_an_order(self):
        self.assert_decision('decline', [
            'no', 'no gracias', 'nopo', 'todavía no', 'aún no', 'seguir',
            'seguir agregando', 'agregar otro', 'otro producto', 'por ahora no',
            'no, por ahora', 'mejor no', 'espera', 'quiero seguir agregando',
        ])

    def test_never_finalizes_a_condition_correction_or_product_request(self):
        self.assert_decision(None, [
            'sí, dale, pero espera', 'sí dale agrega 10 cajas de Cristal',
            'sí dale si hay stock', 'si me haces descuento dale', 'dale si puedes',
            'si no', 'sí, no', 'no, sí', 'no me des el total', 'no quiero total',
            'si dale menos una', 'dale y quita dos packs', 'sí + 2 cajas', 'sí +',
            'si y cambia la primera', 'sí\nagrega la Ultra', 'listo, faltan 2',
            'dame el total del último pedido', 'total con 5% de descuento',
            'total sin impuestos', 'total x 12', 'sí dale 1', 'sí 👎', 'si ❌',
            '¿sí?', 'puede ser', 'no sé', 'como antes', 'última compra', '1',
            '', '  ', '...', '!', None, 'si ' * 100,
        ])
