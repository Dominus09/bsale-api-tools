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
