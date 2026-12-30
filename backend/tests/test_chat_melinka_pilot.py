"""Synthetic requests for the temporary operator-only RUT lookup."""
import os
import unittest
from datetime import datetime, timezone
from unittest.mock import patch
from zoneinfo import ZoneInfo

from fastapi import FastAPI
from fastapi.testclient import TestClient
from backend.routers import chat_melinka as api
from backend.tests.test_chat_melinka_history import CONTACT, HEADERS, KEY, line


BASE = "/api/chat/melinka/"
PILOT = {**HEADERS, "X-Quillotana-Pilot": "rut"}
ENV = dict(CHAT_ERP_TOKEN=KEY, CHAT_PILOT_RUT_PHONE=CONTACT["phone"],
           CHAT_PILOT_RUT_UNTIL="2027-01-06")
ENDPOINTS = [
    ("customer", "variants", api.CUSTOMER_SQL, api.PILOT_CUSTOMER_SQL),
    ("history", "purchases", api.HISTORY_SQL, api.PILOT_HISTORY_SQL),
]


class PilotAccessTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, ENV))
        self.clock = self.enterContext(patch.object(api, "datetime"))
        self.set_hour(2)
        self.read = self.enterContext(patch.object(api, "_read", return_value=[]))
        app = FastAPI()
        app.include_router(api.router, prefix="/api")
        self.http = self.enterContext(TestClient(app))

    def set_hour(self, hour):
        utc = datetime(2027, 1, 7, hour, 30, tzinfo=timezone.utc)
        self.clock.now.side_effect = lambda tz: utc.astimezone(tz)

    def post(self, name, headers=PILOT, data=CONTACT):
        return self.http.post(BASE + name, headers=headers, json=data)

    def test_single_operator_can_read_both_without_verifying_customer(self):
        for name, field, _, sql in ENDPOINTS:
            self.read.return_value = [([1, 2],)] if name == "customer" else [line()]
            response = self.post(name)
            self.assertEqual(response.status_code, 200)
            self.assertIn("no-store", response.headers["cache-control"])
            data = response.json()
            self.assertEqual(set(data), {"verified", "pilot", field})
            self.assertIs(data["verified"], False)
            self.assertIs(data["pilot"], True)
            self.assertTrue(data[field])
            self.read.assert_called_with(sql, (CONTACT["rut"],))
            self.assertNotIn("sales.contact_edits", sql)
            self.assertNotIn(CONTACT["rut"], response.text)
            self.assertNotIn(CONTACT["phone"], response.text)
        self.clock.now.assert_called_with(ZoneInfo("America/Santiago"))

    def test_no_header_repeated_header_other_number_or_invalid_config_use_normal_policy(self):
        for name, field, sql, _ in ENDPOINTS:
            for headers, data, config in [
                (HEADERS, CONTACT, {}),
                ({**PILOT, "X-Quillotana-Pilot":"yes"}, CONTACT, {}),
                (list(PILOT.items())+[("X-Quillotana-Pilot","rut")], CONTACT, {}),
                (PILOT, {**CONTACT,"phone":"56900000002"}, {}),
                (PILOT, CONTACT, {"CHAT_PILOT_RUT_PHONE":""}),
                (PILOT, CONTACT, {"CHAT_PILOT_RUT_PHONE":"*"}),
                (PILOT, CONTACT, {"CHAT_PILOT_RUT_UNTIL":""}),
                (PILOT, CONTACT, {"CHAT_PILOT_RUT_UNTIL":"2027-02-29"}),
                (PILOT, CONTACT, {"CHAT_PILOT_RUT_UNTIL":"20270106"}),
            ]:
                with self.subTest(name=name, config=config), patch.dict(os.environ, config):
                    reply = self.post(name, headers, data)
                    self.assertEqual(reply.json(), {"verified":False, field:[]})
                    self.read.assert_called_with(sql, (CONTACT["rut"], data["phone"][2:]))

    def test_grant_expires_at_midnight_in_santiago_even_after_success(self):
        self.read.side_effect = [[([1],)], [], [line()]]
        self.assertTrue(self.post("customer").json()["pilot"])
        self.set_hour(3)
        self.assertEqual(self.post("history").json(), {"verified":False,"purchases":[]})
        self.read.assert_called_with(api.HISTORY_SQL, (CONTACT["rut"], CONTACT["phone"][2:]))
        # Explicitly verified customers keep normal access.
        self.assertEqual(self.post("history").json().keys(), {"verified", "purchases"})

    def test_cannot_bypass_machine_auth_body_validation_or_missing_customer(self):
        for name, field, _, sql in ENDPOINTS:
            self.assertEqual(self.post(name, {"X-Quillotana-Pilot":"rut"}).status_code, 403)
            for update in ({"pilot":True},{"rut":"12345678-6"},{"phone":"*"}):
                self.assertEqual(self.post(name, data=CONTACT|update).json(), {"verified":False,field:[]})
            self.read.assert_not_called()
            self.assertEqual(self.post(name).json(), {"verified":False,field:[]})
            self.read.assert_called_once_with(sql, (CONTACT["rut"],))
            self.read.reset_mock()
