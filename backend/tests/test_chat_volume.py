"""No live credentials, Bsale or remote DB. Fixed service-only pricing contract."""
import os
import unittest
from unittest.mock import call, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.routers import chat_melinka as channel


PATH = "/api/chat/melinka/volume"
KEY = "test-" + "y" * 40
HEADER = "X-Quillotana-Chat-Key"
OFF = {"available": False}
LINE = {"variant": 11, "units": 120, "sec": 24}
POLICY = dict(boxes=[2, 4, 6, 8, 10, 12, 16, 20, 30, 40], bottles=list(range(1, 11)),
              flour=[1, 2], bonus=[1]*9, bonus_label="Ejemplo", bonus_cap=1, pack_cap=3,
              seller_cap=8, volume_label="Sin acción", volume_min=1, volume_rate=1,
              volume_enabled=False, recovery_days=60, recovery_rate=1, recovery_enabled=False)


def row(policy=POLICY, sku=11, sec=24, confirmed=24, name="Agua", label="600 cc (SEC 24)", stock=999):
    return policy, sku, sec, confirmed, name, label, stock


class VolumeTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, CHAT_ERP_TOKEN=KEY, CHAT_MELINKA_POLICY_ID="91"))
        self.connect = self.enterContext(patch.object(channel, "get_connection"))
        self.db = self.connect.return_value
        self.cur = self.db.cursor.return_value.__enter__.return_value
        self.cur.fetchall.return_value = [row()]
        app = FastAPI()
        app.include_router(channel.router, prefix="/api")
        self.http = self.enterContext(TestClient(app))

    def submit(self, *lines):
        response = self.http.post(PATH, headers={HEADER: KEY}, json={"lines": list(lines)})
        self.assertEqual(response.status_code, 200)
        self.assertIn("no-store", response.headers["cache-control"])
        return response.json()

    def test_service_auth_before_parsing_and_no_parameters(self):
        for headers in ({}, {HEADER: "wrong"}, [(HEADER, KEY), (HEADER, KEY)]):
            denied = self.http.post(PATH, headers=headers, content=b"{")
            self.assertEqual(denied.status_code, 403)
            self.assertIn("no-store", denied.headers["cache-control"])
        self.assertEqual(self.http.post(PATH+"?strategy=1", headers={HEADER: KEY}).status_code, 400)
        self.assertEqual(self.http.get(PATH, headers={HEADER: KEY}).status_code, 405)
        self.assertNotIn(PATH, self.http.get("/openapi.json").json()["paths"])
        self.connect.assert_not_called()

    def test_explicit_admin_approval_required_even_with_valid_token(self):
        del os.environ["CHAT_MELINKA_POLICY_ID"]
        self.assertEqual(self.submit(LINE), OFF)
        for bad in ("", "01", "0", " 1", "-1", "1.5", str(2**63)):
            os.environ["CHAT_MELINKA_POLICY_ID"] = bad
            self.assertEqual(self.submit(LINE), OFF)
        self.connect.assert_not_called()

    def test_strict_request_before_db(self):
        for lines in [[], [LINE]*2, [LINE | {"variant": i} for i in range(1, 10)], [{}], [None]]:
            self.assertEqual(self.submit(*lines), OFF)
        for fields in [dict(variant=False), dict(variant=0), dict(variant=2**53), dict(units=1),
                       dict(units=-24), dict(units=24.0), dict(units=True), dict(units=0),
                       dict(units=240000), dict(sec=True), dict(sec=1), dict(sec=0),
                       dict(sec=10000), dict(discount=5)]:
            self.assertEqual(self.submit(LINE | fields), OFF)
        for raw in [b"{}", b"{", b"[]" + b" " * 2048, b'{"lines":[],"lines":[]}',
                    b'{"lines":[{"variant":2,"variant":11,"units":120,"sec":24}]}',
                    b'{"policy":91,"lines":[{"variant":11,"units":120,"sec":24}]}']:
            self.assertEqual(self.http.post(PATH, content=raw, headers={HEADER: KEY,
                             "content-type": "application/json"}).json(), OFF)
        self.connect.assert_not_called()

    def test_one_read_for_complete_mixed_sec_and_no_private_policy_details(self):
        self.cur.fetchall.return_value = [row(sku=29, sec=6, confirmed=6, label="SEC 6"), row()]
        result = self.submit(LINE, dict(variant=29, units=12, sec=6))
        self.assertEqual(result, {"available": True, "boxes": 7, "rate": 3, "missing": 1, "next_rate": 4})
        self.assertEqual(self.cur.execute.call_args_list, [
            call("SET TRANSACTION READ ONLY"), call("SET LOCAL statement_timeout = '8s'"),
            call(channel.VOLUME_SQL, (91, [11, 29]))])
        self.db.commit.assert_not_called()
        self.db.rollback.assert_called_once()
        self.db.close.assert_called_once()

    def test_thresholds_and_management_approval_boundary(self):
        for boxes, rate, missing in [(1, 0, 1), (2, 1, 2), (5, 2, 1), (20, 8, None), (29, 8, None)]:
            self.assertEqual(self.submit(LINE | dict(units=boxes*24)), dict(
                available=True, boxes=boxes, rate=rate, missing=missing, next_rate=rate+1 if missing else None))
        self.assertEqual(self.submit(LINE | dict(units=30*24)), OFF)
        self.cur.fetchall.return_value = [row(policy=POLICY | {"seller_cap": 3})]
        self.assertEqual(self.submit(LINE | dict(units=6*24))["next_rate"], None)
        self.assertEqual(self.submit(LINE | dict(units=8*24)), OFF)

    def test_no_partial_mix_no_promotions_no_unsupported_matrix(self):
        self.assertEqual(self.submit(LINE, LINE | {"variant": 12}), OFF)
        for rows in ([], [row(), row()], [row(sku=7)], [row(confirmed=None)], [row(confirmed=12)],
                     [row(sec=12, confirmed=12)], [row(label="SEC 6")], [row(stock=119)],
                     [row(stock=None)], [row(stock="NaN")], [row(name="Jugo + vaso")],
                     [row(name="Pack x12")], [row(label="Maleta")], [row(label="Oferta")]):
            self.cur.fetchall.return_value = rows
            self.assertEqual(self.submit(LINE), OFF)
        for changes in [dict(action={}), dict(volume_enabled=True), dict(recovery_enabled=True),
                        dict(seller_cap=9), dict(seller_cap=True), dict(boxes=[4]*10),
                        dict(boxes=[True]*10), dict(boxes=list(range(10))), dict(boxes=[2]),
                        dict(bonus=[]), dict(bonus_cap=9), dict(pack_cap=9), dict(volume_enabled=0)]:
            self.cur.fetchall.return_value = [row(policy=POLICY | changes)]
            self.assertEqual(self.submit(LINE), OFF)
        self.cur.fetchall.side_effect = RuntimeError("private")
        self.assertEqual(self.submit(LINE), OFF)

    def test_snapshot_filters(self):
        sql = " ".join(channel.VOLUME_SQL.split())
        for condition in ("s.status = 'published'", "BETWEEN s.starts_on AND s.ends_on",
                          "cardinality(s.seller_codes) = 0", "s.id = x.approved", "other.policy->'action'",
                          "r.mode = 'boxes'", "r.restriction IS NULL", "r.special_rate IS NULL",
                          "r.joker_from IS NULL", "v.conflict IS FALSE", "v.sec = r.confirmed_sec",
                          "vp.price_list_id = 16", "st.office_id = 1", "st.company_id = 3",
                          "vp.api_fetched_at BETWEEN", "st.api_fetched_at BETWEEN"):
            self.assertIn(condition, sql)
