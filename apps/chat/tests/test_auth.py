import os
import unittest
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

import auth


ORIGIN = "https://chat.example.test"
ENV = {
    "CHAT_USERNAME": "atención",
    "CHAT_PASSWORD": "prueba-ficticia-de-sesión",
    "CHAT_ORIGIN": ORIGIN,
}
LOGIN = {"username": ENV["CHAT_USERNAME"], "password": ENV["CHAT_PASSWORD"]}
HEADERS = {"Origin": ORIGIN}


def make_app():
    app = FastAPI()
    with patch.dict(os.environ, ENV):
        auth.install(app)

    @app.get("/")
    @app.get("/health")
    @app.get("/api")
    @app.get("/api/login/other")
    @app.get("/api/chats")
    @app.post("/api/chats")
    async def ok():
        return {"ok": True}

    return app


class AuthTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(make_app(), base_url=ORIGIN)
        self.addCleanup(self.client.close)

    def login(self):
        response = self.client.post("/api/login", json=LOGIN, headers=HEADERS)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"ok": True})
        self.assertEqual(response.headers["cache-control"], "no-store")
        return response

    def check_error(self, response, status):
        self.assertEqual(response.status_code, status)
        self.assertEqual(set(response.json()), {"detail"})
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertNotIn(LOGIN["password"], response.text)

    def test_public_and_protected_paths(self):
        for path in ("/", "/health"):
            self.assertEqual(self.client.get(path).status_code, 200)
        for path in ("/api", "/api/chats", "/api/login/other", "/api/unknown", "/api%2Fchats"):
            self.check_error(self.client.get(path), 401)
        self.check_error(self.client.post("/api/logout", headers=HEADERS), 401)
        self.check_error(self.client.post("/api/chats", headers=HEADERS), 401)

    def test_login_and_logout_revoke_cookie(self):
        cookie_header = self.login().headers["set-cookie"].lower()
        for flag in ("secure", "httponly", "samesite=strict", "path=/", f"max-age={auth.TTL}"):
            self.assertIn(flag, cookie_header)
        self.assertNotIn("domain=", cookie_header)
        token = self.client.cookies[auth.COOKIE]
        self.assertGreaterEqual(len(token), 40)
        response = self.client.get("/api/chats")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertEqual(self.client.post("/api/chats", headers=HEADERS).status_code, 200)
        response = self.client.post("/api/logout", headers=HEADERS)
        self.assertEqual(response.json(), {"ok": True})
        self.assertNotIn(auth.COOKIE, self.client.cookies)
        self.check_error(self.client.get("/api/chats", headers={"Cookie": f"{auth.COOKIE}={token}"}), 401)

    def test_relogin_rotates_and_expiry_is_enforced_server_side(self):
        with patch.object(auth, "monotonic", return_value=1) as clock:
            self.login()
            old = self.client.cookies[auth.COOKIE]
            self.login()
            self.assertNotEqual(old, self.client.cookies[auth.COOKIE])
            self.check_error(self.client.get("/api/chats", headers={"Cookie": f"{auth.COOKIE}={old}"}), 401)
            clock.return_value = auth.TTL + 1
            self.check_error(self.client.get("/api/chats"), 401)

    def test_origin_restrictions(self):
        for headers in ({}, {"Origin": ORIGIN + ".other.test"}, {"Origin": "null"},
                        {"Origin": ORIGIN + "/"}, [("Origin", ORIGIN), ("Origin", ORIGIN)]):
            self.check_error(self.client.post("/api/login", json=LOGIN, headers=headers), 403)
        self.login()
        self.check_error(self.client.get("/api/chats", headers={"Origin": "https://other.test"}), 403)
        for method in ("POST", "PUT", "PATCH", "DELETE"):
            self.check_error(self.client.request(method, "/api/chats"), 403)
        self.check_error(self.client.post("/api/logout"), 403)
        self.assertEqual(self.client.get("/api/chats").status_code, 200)

    def test_no_secret_echo_on_bad_input(self):
        for data in ([], {"username": 1, "password": LOGIN["password"]}, {**LOGIN, "password": "x" * 20000}):
            self.check_error(self.client.post("/api/login", json=data, headers=HEADERS), 400)
        headers = {**HEADERS, "Content-Type": "application/json"}
        for body in (b"{", br'{"username":"a","password":"\ud800"}'):
            self.check_error(self.client.post("/api/login", content=body, headers=headers), 400)
        self.check_error(self.client.post("/api/login", data=LOGIN, headers=HEADERS), 400)

    def test_prefix_mount_keeps_api_protected(self):
        parent = FastAPI()
        parent.mount("/chat", make_app())
        with TestClient(parent, base_url=ORIGIN) as client:
            self.check_error(client.get("/chat/api/chats"), 401)
            self.check_error(client.post("/chat/api/login", json=LOGIN), 403)

    def test_rate_limit_and_recovery(self):
        with patch.object(auth, "monotonic", return_value=0) as clock:
            for i in range(auth.PER_CLIENT):
                data = {**LOGIN, ("password" if i % 2 else "username"): "incorrecto"}
                headers = {**HEADERS, "X-Forwarded-For": f"192.0.2.{i}"}
                self.check_error(self.client.post("/api/login", json=data, headers=headers), 401)
            limited = self.client.post("/api/login", json=LOGIN, headers=HEADERS)
            self.check_error(limited, 429)
            self.assertEqual(limited.headers["retry-after"], str(auth.WINDOW))
            clock.return_value = auth.WINDOW
            self.login()

    def test_eight_character_password_allows_login(self):
        password = "x" * 8
        with patch.dict(ENV, CHAT_PASSWORD=password), TestClient(make_app(), base_url=ORIGIN) as client:
            result = client.post("/api/login", json={**LOGIN, "password": password}, headers=HEADERS)
            self.assertEqual(result.status_code, 200)
            self.assertEqual(client.get("/api/chats").status_code, 200)

    def test_reject_invalid_configuration(self):
        for field, value in (("CHAT_USERNAME", " "), ("CHAT_PASSWORD", "x" * 7),
                             ("CHAT_PASSWORD", " " + "x" * 7),
                             ("CHAT_PASSWORD", " " * 20), ("CHAT_ORIGIN", "http://chat.example.test"),
                             ("CHAT_ORIGIN", ORIGIN + "/"), ("CHAT_ORIGIN", ORIGIN + "?other=1"),
                             ("CHAT_ORIGIN", "https://user:secret@chat.example.test")):
            with patch.dict(os.environ, {**ENV, field: value}), self.assertRaises(RuntimeError):
                auth.install(FastAPI())


if __name__ == "__main__":
    unittest.main()
