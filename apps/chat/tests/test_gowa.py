"""No network calls or real credentials. Run from apps/chat with unittest discover."""
import json
import unittest
from unittest.mock import patch

import httpx

from gowa import Gowa, GowaError

PHONE = "56900000000"
JID = PHONE + "@s.whatsapp.net"
HOST = "http://gowa-test:3000"
SINCE = 1735689600
DEVICE = "Demo + uno"
STATUS = {"device_id": DEVICE, "is_connected": True, "is_logged_in": True}
TEXT = {
    "chat_jid": JID, "sender_jid": JID, "is_from_me": False,
    "content": "Consulta de prueba", "id": "new", "timestamp": "2025-01-01T00:00:02Z",
}


def success(**results):
    return httpx.Response(200, json={"code": "SUCCESS", "results": results})


class GowaTest(unittest.TestCase):
    def adapter(self, response, device=DEVICE, **options):
        requests = []

        def handler(request):
            requests.append(request)
            if isinstance(response, Exception):
                raise response
            return response

        factory = httpx.Client
        transport = httpx.MockTransport(handler)
        with patch("gowa.httpx.Client", side_effect=lambda **kw: factory(transport=transport, **kw)) as cls:
            client = Gowa(HOST, device, "admin:fake", **options)
        self.addCleanup(client.close)
        self.assertFalse(cls.call_args.kwargs["trust_env"])
        self.assertFalse(cls.call_args.kwargs["follow_redirects"])
        return client, requests

    def test_check_device_scoped_path_and_timeout(self):
        client, requests = self.adapter(success(**STATUS, jid="private", is_business=True))
        self.assertIsNone(client.check_device())
        req, = requests
        self.assertEqual(req.method, "GET")
        self.assertEqual(req.url.raw_path, b"/devices/Demo%20%2B%20uno/status")
        self.assertEqual(req.headers["X-Device-Id"], "Demo %2B uno")
        self.assertTrue(req.headers["Authorization"].startswith("Basic "))
        self.assertEqual(req.extensions["timeout"]["read"], 6.0)

    def test_check_device_requires_exact_id_and_boolean_flags(self):
        for changes, hint in [
            ({"device_id": "other-private"}, "GOWA_DEVICE_ID"),
            ({"device_id": None}, "GOWA_DEVICE_ID"),
            ({"is_connected": False}, "desconectado"),
            ({"is_connected": False, "is_logged_in": False}, "sesión"),
            ({"is_logged_in": False}, "sesión"),
            ({"is_logged_in": 1}, "inválido"),
            ({"is_connected": "true"}, "inválido"),
            ({"is_connected": None}, "inválido"),
        ]:
            with self.subTest(changes=changes):
                client, requests = self.adapter(success(**(STATUS | changes)))
                with self.assertRaisesRegex(GowaError, hint) as error:
                    client.check_device()
                self.assertEqual(error.exception.status_code, 200)
                self.assertNotIn("private", str(error.exception))
                self.assertNotIn(DEVICE, str(error.exception))
                self.assertEqual(len(requests), 1)

    def test_configuration_hints_do_not_guess_a_device(self):
        for device, hint in [
            ('"private"', "comillas"), ("'private'", "comillas"),
            ("“private”", "comillas"), ("private%20one", "espacios"),
            ("..", "GOWA_DEVICE_ID"),
        ]:
            with self.subTest(device=device):
                client, requests = self.adapter(success(**STATUS), device=device)
                with self.assertRaisesRegex(GowaError, hint) as error:
                    client.check_device()
                self.assertNotIn("private", str(error.exception))
                with self.assertRaisesRegex(GowaError, hint):
                    client.messages(PHONE, SINCE)
                self.assertFalse(requests)

    def test_safe_http_diagnostics_for_status_and_chat(self):
        for check in (True, False):
            for status, code, hint in [
                (401, "INVALID_DEVICE_API_KEY", "credenciales"),
                (403, "FORBIDDEN", "permiso"),
                (404, "DEVICE_NOT_FOUND", "GOWA_DEVICE_ID"),
                (404, "NOT_FOUND", "GOWA_DEVICE_ID" if check else "ruta"),
                (404, "private-error", "ruta"),
                (404, None, "sin JSON"),
                (409, "DEVICE_NOT_READY", "sesión"),
            ]:
                with self.subTest(check=check, status=status, code=code):
                    data = {"code": code, "message": "private", "results": {"device_id": DEVICE}}
                    response = (httpx.Response(status, json=data) if code
                                else httpx.Response(status, html="<p>private</p>"))
                    client, requests = self.adapter(response)
                    with self.assertRaisesRegex(GowaError, hint) as error:
                        if check:
                            client.check_device()
                        else:
                            client.messages(PHONE, SINCE)
                    self.assertEqual(error.exception.status_code, status)
                    self.assertIn(str(status), str(error.exception))
                    for secret in ("private", DEVICE, PHONE, HOST, "fake"):
                        self.assertNotIn(secret, str(error.exception))
                    self.assertEqual(len(requests), 1)

    def test_status_timeout_is_sanitized_and_never_retried(self):
        client, requests = self.adapter(httpx.ReadTimeout("private"), device_key="fake-device-key")
        with self.assertRaisesRegex(GowaError, "red privada") as error:
            client.check_device()
        self.assertNotIn("private", str(error.exception))
        req, = requests
        self.assertEqual(req.headers["Authorization"], "Bearer fake-device-key")

    def test_status_requires_gowa_success_without_redirects(self):
        for response in [
            httpx.Response(200, html="private"),
            httpx.Response(200, json={"code": "private", "results": STATUS}),
            httpx.Response(302, headers={"Location": "https://private.example"}),
        ]:
            client, requests = self.adapter(response)
            with self.assertRaisesRegex(GowaError, "GOWA_URL") as error:
                client.check_device()
            self.assertNotIn("private", str(error.exception))
            self.assertEqual(len(requests), 1)

    def test_exact_chat_and_date_without_media_groups_or_other_contacts(self):
        mixed = [TEXT, TEXT | {"id": "sent", "is_from_me": True, "sender_jid": "self",
                               "timestamp": "2024-12-31T21:00:00-03:00"}]
        for invalid in [
            {"id": ""}, {"timestamp": "2024-12-31T23:59:59Z"},
            {"chat_jid": "test@g.us"}, {"chat_jid": "other@s.whatsapp.net"},
            {"sender_jid": "123@lid"}, {"timestamp": "2026-01-01"},
            {"timestamp": "error"}, {"media_type": "audio"}, {"media_type": "call"},
            {"is_from_me": 0}, {"content": " "}, {"content": None},
        ]:
            mixed.append(TEXT | invalid)
        client, requests = self.adapter(success(data=mixed + [None], chat_info={"jid": JID}))
        self.assertEqual(client.messages(PHONE, SINCE), [
            {"id": "sent", "body": TEXT["content"], "outgoing": True, "ts": SINCE},
            {"id": "new", "body": TEXT["content"], "outgoing": False, "ts": SINCE + 2},
        ])
        req, = requests
        self.assertEqual(req.method, "GET")
        self.assertEqual(req.url.path, "/chat/" + JID + "/messages")
        self.assertEqual(dict(req.url.params), {"limit": "100", "start_time": "2025-01-01T00:00:00+00:00"})
        self.assertEqual(req.headers["X-Device-Id"], "Demo %2B uno")
        self.assertTrue(req.headers["Authorization"].startswith("Basic "))

    def test_no_history_before_enabling(self):
        client, requests = self.adapter(success(data=[]))
        self.assertEqual(client.messages(PHONE, SINCE), [])
        for since in (None, 0, -1, "1", True, 10**100):
            with self.assertRaises(GowaError):
                client.messages(PHONE, since)
        self.assertEqual(len(requests), 1)

    def test_chat_mismatch_and_nonstandard_payload(self):
        for response in [success(data=[TEXT], chat_info={"jid": "other"}), success(data={}),
                         httpx.Response(200, text="fake-private"),
                         httpx.Response(200, json={"code": "ERROR", "message": "fake-private"})]:
            client, _ = self.adapter(response)
            with self.assertRaises(GowaError) as error:
                client.messages(PHONE, SINCE)
            self.assertNotIn("fake-private", str(error.exception))

    def test_send_with_scoped_device_key(self):
        client, requests = self.adapter(success(message_id="accepted"), device_key="fake-device-key")
        self.assertEqual(client.send(PHONE, "¡Hola!", idempotency_key="test-1"), "accepted")
        req, = requests
        self.assertEqual(req.method, "POST")
        self.assertEqual(req.url.path, "/send/message")
        self.assertEqual(req.headers["Authorization"], "Bearer fake-device-key")
        self.assertEqual(req.headers["Idempotency-Key"], "test-1")
        self.assertEqual(json.loads(req.content), {"phone": PHONE, "message": "¡Hola!"})

    def test_malformed_targets_never_requested(self):
        client, requests = self.adapter(success())
        for phone in ["", JID, "+56900000000", "1@g.us", "status@broadcast", "../../chats"]:
            with self.assertRaises(GowaError):
                client.messages(phone, SINCE)
            with self.assertRaises(GowaError):
                client.send(phone, "Hola")
        with self.assertRaises(GowaError):
            client.send(PHONE, " ", "abc")
        with self.assertRaises(GowaError):
            client.send(PHONE, "Hola", "bad\nheader")
        self.assertFalse(requests)

    def test_reject_unsafe_url_and_incomplete_credentials(self):
        for url in ["http://public.example", "http://8.8.8.8", "file:///foo",
                    "https://admin:pass@example.com", "https://server.example?secret=test"]:
            with self.assertRaises(GowaError):
                Gowa(url, "Demo", "user:pass")
        with self.assertRaises(GowaError):
            Gowa(HOST, "Demo", "missing-user")

    def test_errors_dont_retry_or_expose_details(self):
        for status in (302, 401, 403, 404, 429, 503):
            client, requests = self.adapter(httpx.Response(
                status, text="fake-sensitive", headers={"Location": "https://other.example"}))
            with self.assertRaises(GowaError) as error:
                client.send(PHONE, "Hola")
            self.assertEqual(len(requests), 1)
            self.assertEqual(str(error.exception), f"GOWA HTTP {status}.")
            self.assertEqual(error.exception.status_code, status)

    def test_ambiguous_send_stops_after_one_attempt(self):
        for reply in [httpx.ReadTimeout("fake-private"), success(schedule_id="unexpected")]:
            client, requests = self.adapter(reply)
            with self.assertRaises(GowaError) as error:
                client.send(PHONE, "Hola")
            self.assertNotIn("fake-private", str(error.exception))
            self.assertEqual(len(requests), 1)
