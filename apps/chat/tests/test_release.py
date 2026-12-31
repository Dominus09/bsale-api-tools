"""The public health check and private inbox identify the same running backend."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import luna

if __package__:
    from . import test_api as api, test_theme as ui
else:
    import test_api as api, test_theme as ui


class ReleaseTests(unittest.TestCase):
    setUp = api.ApiTests.setUp
    login = api.ApiTests.login

    def test_release_matches_inbox_without_exposing_settings(self):
        health = self.client.get("/health")
        self.assertEqual(health.status_code, 200)
        self.assertEqual(health.json(), {"ok": True, "release": luna.RELEASE})
        self.assertRegex(luna.RELEASE, r"^Luna \d+\.\d+ · [0-9a-f]{10}$")
        self.assertEqual(health.headers["cache-control"], "no-store")
        self.assertEqual(self.client.get("/api/state").status_code, 401)
        self.login()
        self.assertEqual(self.client.get("/api/state").json()["release"], health.json()["release"])
        self.gateway.send.assert_not_called()
        self.model.assert_not_called()

    def test_fingerprint_depends_on_source_not_configuration_or_runtime_data(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "checkout.py"
            source.write_text("answer = 1")
            before = luna._fingerprint(root)
            (root / ".env").write_text("TEST=ignored")
            (root / "chat.sqlite").write_bytes(b"sample")
            (root / "tests").mkdir()
            (root / "tests" / "test_example.py").touch()
            self.assertEqual(luna._fingerprint(root), before)
            source.write_text("answer = 2")
            self.assertNotEqual(luna._fingerprint(root), before)


@unittest.skipUnless(ui.sync_playwright, "Requiere Playwright")
@unittest.skipUnless((ui.main.OUT / "index.html").is_file(), "Primero ejecuta npm run build")
class ReleaseDisplayTests(unittest.TestCase):
    setUp = ui.ThemeTests.setUp
    local_only = ui.ThemeTests.local_only

    def test_settings_identify_backend_on_mobile_and_desktop(self):
        page = self.browser.new_page(viewport=dict(width=360, height=760), service_workers="block")
        page.context.route("**/*", self.local_only)
        page.set_default_timeout(4500)
        page.goto(ui.ORIGIN)
        page.get_by_label("Usuario", exact=True).fill(ui.ENV["CHAT_USERNAME"])
        page.get_by_label("Contraseña", exact=True).fill(ui.ENV["CHAT_PASSWORD"])
        page.get_by_role("button", name="Entrar a la bandeja").click()
        page.get_by_role("button", name="Asistente y consumo", exact=True).click()
        dialog = page.get_by_role("dialog")
        for width in (360, 1440):
            page.set_viewport_size(dict(width=width, height=760))
            ui.expect(dialog.get_by_text(luna.RELEASE, exact=True)).to_be_visible()
            self.assertTrue(dialog.evaluate("el => el.scrollWidth <= el.clientWidth"))
