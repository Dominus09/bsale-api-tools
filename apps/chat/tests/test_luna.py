import unittest
from unittest.mock import patch

import httpx

import luna


def completed():
    return {
        "model": "gpt-6-luna-2026-09-22", "status": "completed", "service_tier": "default",
        "usage": {"input_tokens": 350, "output_tokens": 42},
        "output": [
            {"type": "reasoning", "content": []},
            {"role": "assistant", "type": "message", "content": [
                {"type": "output_text", "text": "Hola, ¿cómo estás?"}
            ]},
        ],
    }


LAST = {"body": "¿Cuándo es el despacho?", "outgoing": False, "private": "metadata"}


class LunaTests(unittest.TestCase):
    def setUp(self):
        patcher = patch.object(luna.httpx, "post")
        self.post = patcher.start()
        self.addCleanup(patcher.stop)
        self.post.return_value = httpx.Response(200, json=completed())
        self.get = self.enterContext(patch.object(luna.httpx, "get"))

    def test_check_model_only_reads_metadata(self):
        self.get.return_value = httpx.Response(200, json={"object": "model", "id": "gpt-6-luna"})
        self.assertIsNone(luna.check_model(" test-key "))
        self.get.assert_called_once_with(
            "https://api.openai.com/v1/models/gpt-6-luna",
            headers={"Authorization": "Bearer test-key"},
            timeout=6.0, follow_redirects=False, trust_env=False,
        )
        self.post.assert_not_called()

    def test_check_model_rejects_bad_key_before_network(self):
        for key in ("", "  ", None, "test-key\nfoo", "test-key💬"):
            with self.assertRaises(luna.LunaError) as error:
                luna.check_model(key)
            self.assertNotIn("test-key", str(error.exception))
        self.get.assert_not_called()
        self.post.assert_not_called()

    def test_check_model_fails_closed_without_leaking_or_retrying(self):
        for fault in [
            httpx.ReadTimeout("test-key"), httpx.Response(200, text="test-key"),
            httpx.Response(302, headers={"Location": "https://example.com/test-key"}),
            httpx.Response(200, json=[]), httpx.Response(200, json={"id": luna.MODEL}),
            httpx.Response(200, json={"object": "model", "id": "test-key"}),
            httpx.Response(200, json={"object": "response", "id": luna.MODEL}),
            httpx.Response(200, json={"object": "model", "id": luna.MODEL, "error": "test-key"}),
        ]:
            self.get.reset_mock()
            self.get.side_effect = [fault]
            with self.assertRaises(luna.LunaError) as error:
                luna.check_model("test-key")
            self.assertNotIn("test-key", str(error.exception))
            self.get.assert_called_once()
        self.post.assert_not_called()

    def test_metadata_and_generation_report_distinct_permissions(self):
        denied = httpx.Response(403, text="test-key")
        self.get.return_value = self.post.return_value = denied
        with self.assertRaises(luna.LunaError) as metadata:
            luna.check_model("test-key")
        self.assertIn("lectura de modelos", str(metadata.exception))
        self.assertIn("no verifica", str(metadata.exception))
        with self.assertRaises(luna.LunaError) as generation:
            luna.generate("test-key", "", [LAST])
        self.assertIn("generar respuestas", str(generation.exception))
        self.assertNotIn("lectura de modelos", str(generation.exception))
        for error in (metadata, generation):
            self.assertNotIn("test-key", str(error.exception))
        self.get.assert_called_once()
        self.post.assert_called_once()

    def test_http_faults_give_only_safe_actions(self):
        for status, fields, hint in [
            (401, {}, "clave"), (404, {}, "acceso"), (503, {}, "estado del servicio"),
            (429, {"code": "insufficient_quota"}, "límite de gasto"),
            (429, {"type": "insufficient_quota"}, "saldo"),
            (429, {"code": "organization_usage_limit_exceeded"}, "mensual"),
            (429, {"code": "rate_limit_exceeded"}, "frecuencia"),
            (429, {"type": "rate_limit_error", "code": "slow_down"}, "frecuencia"),
            (429, {"code": "test-key"}, "límites de solicitudes"),
        ]:
            with self.subTest(status=status, fields=fields):
                fault = httpx.Response(status, json={"error": {"message": "test-key", **fields}})
                self.get.return_value = self.post.return_value = fault
                self.get.reset_mock()
                self.post.reset_mock()
                for call, args in [(luna.check_model, ()), (luna.generate, ("", [LAST]))]:
                    with self.assertRaises(luna.LunaError) as error:
                        call("test-key", *args)
                    self.assertIn(hint, str(error.exception))
                    self.assertNotIn("test-key", str(error.exception))
                self.get.assert_called_once()
                self.post.assert_called_once()

    def test_one_scoped_call_bounded_and_metered(self):
        history = [{"body": "fuera", "outgoing": 1}] * 10
        history += [{"body": "mensaje", "outgoing": i % 2} for i in range(1, 6)]
        actual = luna.generate("dummy", "Instrucción del negocio", history + [LAST])
        self.post.assert_called_once()
        spec = self.post.call_args.kwargs
        self.assertEqual(self.post.call_args.args, ("https://api.openai.com/v1/responses",))
        self.assertFalse(spec["follow_redirects"])
        self.assertFalse(spec["trust_env"])
        payload = spec["json"]
        self.assertEqual(payload["service_tier"], "default")
        self.assertEqual(payload["model"], "gpt-6-luna")
        self.assertEqual(payload["reasoning"], {"effort": "none"})
        self.assertEqual(payload["max_output_tokens"], 300)
        self.assertFalse(payload["store"])
        self.assertNotIn("tools", payload)
        self.assertIn("Instrucción del negocio", payload["instructions"])
        self.assertIn("No inventes", payload["instructions"])
        self.assertNotIn("dummy", str(payload))
        self.assertNotIn("fuera", str(payload))
        self.assertNotIn("metadata", str(payload))
        self.assertEqual(len(payload["input"]), 6)
        self.assertEqual(payload["input"][-1], {"role": "user", "content": LAST["body"]})
        self.assertEqual(payload["input"][-2]["role"], "assistant")
        self.assertEqual(actual, {
            "model": completed()["model"], "body": "Hola, ¿cómo estás?",
            "input_tokens": 350, "output_tokens": 42, "cost_usd_micro": 56,
        })

    def test_product_clarification_keeps_quotations_with_erp(self):
        request = "¿Me cotizas dos cajas de cerveza?"
        self.post.return_value = httpx.Response(200, json=completed() | {
            "output": [{"role": "assistant", "type": "message", "content": [
                {"type": "output_text", "text": "¿Qué marca y formato de cerveza necesitas?"}
            ]}]
        })
        result = luna.generate("dummy", "", [{"body": request, "outgoing": False}])
        self.assertEqual(result["body"], "¿Qué marca y formato de cerveza necesitas?")
        payload = self.post.call_args.kwargs["json"]
        self.assertEqual(payload["input"], [{"role": "user", "content": request}])
        self.assertNotIn("tools", payload)
        rules = payload["instructions"]
        self.assertNotIn("alcohol", rules)
        self.assertIn("Solo el ERP cotiza", rules)
        self.assertIn("producto exacto, formato y cantidad", rules)
        self.assertIn("No confirmes pedidos", rules)

    def test_limits_and_default(self):
        self.assertLessEqual(len(luna._RULES.encode()) + 2, 1000)
        self.assertLessEqual(len(luna.DEFAULT_PROMPT), luna.MAX_PROMPT)
        previous = {"body": "🙂" * 1000, "outgoing": True}
        newest = {"body": "🙂" * 1024, "outgoing": False}
        luna.generate("dummy", "", [previous, newest])
        payload = self.post.call_args.kwargs["json"]
        self.assertIn(luna.DEFAULT_PROMPT, payload["instructions"])
        self.assertEqual(payload["input"], [{"role": "user", "content": newest["body"]}])

    def test_no_request_for_invalid_input(self):
        for key, prompt, history in [
            (" ", "", [LAST]), ("k", "x" * 1501, [LAST]), ("k", "", []),
            ("k", "", [{"outgoing": True, "body": "respondido"}]),
            ("k", "", [{"body": "desconocido"}]),
            ("k", "", [LAST | {"body": " "}]),
            ("k", "", [LAST | {"body": "🙂" * 1025}]),
        ]:
            with self.assertRaises(luna.LunaError):
                luna.generate(key, prompt, history)
        self.post.assert_not_called()

    def test_meter_reconciles_cache_subsets_and_rounds_up(self):
        self.assertEqual(luna._usage({
            "input_tokens": 12000, "output_tokens": 100,
            "input_tokens_details": {
                "cached_tokens": 4000, "cache_write_tokens": 7000,
                "cache_write_tokens_details": {"ttl_30m_tokens": 3000, "ttl_12h_tokens": 4000}
            }
        })["cost_usd_micro"], 1565)
        self.assertEqual(luna._usage({"input_tokens": 2, "output_tokens": 1})["cost_usd_micro"], 1)
        worst = luna._usage({
            "input_tokens": 15400, "output_tokens": 300,
            "input_tokens_details": {"cache_write_tokens": 15400,
                "cache_write_tokens_details": {"ttl_12h_tokens": 15400}}
        })
        self.assertLessEqual(worst["cost_usd_micro"], luna.RESERVE_USD_MICRO)

    def test_no_partial_or_unaccounted_output(self):
        for invalid in [
            {"usage": {}}, {"usage": {"input_tokens": 17, "output_tokens": -10}},
            {"service_tier": "fast"}, {"model": "otro"}, {"status": "incomplete"},
            {"output": []}, {"output": [{"type": "message", "role": "assistant",
                                        "content": [{"type": "refusal", "refusal": "secret"}]}]},
        ]:
            self.post.return_value = httpx.Response(200, json=completed() | invalid)
            with self.assertRaises(luna.LunaError) as error:
                luna.generate("secret", "", [LAST])
            self.assertNotIn("secret", str(error.exception))

    def test_errors_do_not_leak_or_retry(self):
        for fault in [httpx.Response(429, text="secret"), httpx.Response(200, text="secret"),
                      httpx.ReadTimeout("secret")]:
            self.post.reset_mock()
            self.post.side_effect = [fault]
            with self.assertRaises(luna.LunaError) as error:
                luna.generate("secret", "", [LAST])
            self.assertNotIn("secret", str(error.exception))
            self.post.assert_called_once()
