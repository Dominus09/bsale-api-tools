"""Las etiquetas, la importación y la exportación de precios comparten origen y permisos."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

from backend.auth.multiapp import MultiAppScope
from backend.routers import labels
from backend.services import label_prices as prices


NOW = datetime(2026, 12, 23, 16, 35, tzinfo=timezone.utc)
USER = {"role": "operativo", "_multiapp_scope": MultiAppScope(company_ids=(1, 2, 3))}


@pytest.fixture
def db(monkeypatch):
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.return_value = ("Supermercado", NOW - timedelta(minutes=10), "SUCCESS")
    cur.fetchall.return_value = [(31539, "7802100006110", "CR", "Cristal", "650 cc", "Cervezas", 1350)]
    monkeypatch.setattr(prices, "_now", lambda: NOW)
    monkeypatch.setattr(prices, "_cache", {})
    monkeypatch.setattr(prices, "get_connection", lambda: conn)
    return conn, cur


def test_export_matches_scan_and_uses_only_fresh_gross(db):
    conn, cur = db
    item = labels.get_label_product(3, 12, "7802100006110", USER)
    body = labels.export_price_list(3, 12, USER)
    assert item["price"] == 1350 == body["rows"][0]["price_gross"]
    assert body["rows"] == [{
        "product_type": "Cervezas", "product_name": "Cristal", "variant_name": "650 cc",
        "barcode": "7802100006110", "sku": "CR", "price_gross": 1350,
        "price_list_name": "Supermercado", "variant_id": 31539,
    }]
    sql, params = cur.execute.call_args.args
    assert "bsale_raw.variant_prices" in sql and "vp.variant_value_with_taxes" in sql
    assert "vp.missing_since IS NULL" in sql and "vp.api_fetched_at >=" in sql
    assert "v.state = 0" in sql and "v.missing_since IS NULL" in sql
    assert "vp.company_id = v.company_id" in sql and "vp.variant_id = v.bsale_id" in sql
    assert "LIMIT" not in sql and "price_net" not in sql and "bsale.variant_prices" not in sql
    assert params == (12, NOW - timedelta(hours=2), 3)
    assert cur.execute.call_args_list[0].args[1] == ("price_list:12", 3, 12)
    assert conn.close.called and not conn.commit.called


@pytest.mark.parametrize("value", [None, -1, 0, float("inf"), "NaN", "bad"])
def test_invalid_gross_is_not_replaced_by_net(db, value):
    db[1].fetchall.return_value = [(2, "123", None, "A", None, None, value)]
    assert labels.get_label_product(3, 12, "123", USER)["price"] is None


@pytest.mark.parametrize("row", [
    None, ("S", None, "SUCCESS"), ("S", NOW, "FAILED"), ("S", NOW, "PARTIAL"),
    ("S", NOW - timedelta(hours=3), "SUCCESS"), ("S", NOW + timedelta(hours=1), "SUCCESS"),
])
def test_stale_or_failed_source_never_returns_old_prices(db, row):
    db[1].fetchone.return_value = row
    status = labels.label_price_status(3, 12, USER)
    assert not status["ready"] and status["message"]
    with pytest.raises(HTTPException) as exc:
        labels.export_price_list(3, 12, USER)
    assert exc.value.status_code == 503
    db[1].fetchall.assert_not_called()


def test_running_uses_last_success_not_last_attempt(db):
    db[1].fetchone.return_value = ("S", NOW - timedelta(minutes=31), "RUNNING")
    status = labels.label_price_status(3, 12, USER)
    assert status["ready"] and status["updated_at"] == (NOW - timedelta(minutes=31)).isoformat()


def test_batch_by_active_variant_keeps_leading_zeros_and_refuses_ambiguity(db):
    cur = db[1]
    cur.fetchall.return_value = [
        (1, "012345678901", "", "Agua", "1 L", None, 900),
        (2, "555", "", "A", "", None, 490),
        (3, "555", "", "B", "", None, 990),
    ]
    body = labels.LabelResolveBody(company_id=3, price_list_id=12, items=[
        {"barcode": "12345678901", "quantity": 3}, {"barcode": "012345678901", "quantity": 2},
        {"barcode": "555"}, {"barcode": "0000"},
    ])
    res = labels.resolve_label_products(body, USER)
    assert len(res["resolved"]) == 1 and res["resolved"][0]["quantity"] == 5
    assert res["resolved"][0]["matched_barcode"] == "012345678901"
    assert len(res["errors"]) == 2 and "varias variantes" in res["errors"][0]["error"]
    assert cur.execute.call_count == 2
    with pytest.raises(HTTPException) as exc:
        labels.get_label_product(3, 12, "555", USER)
    assert exc.value.status_code == 409


def test_direct_isolated_verified_list_per_company_and_expiration(db, monkeypatch):
    conn, cur = db
    cur.fetchone.return_value = ("Empresa", "BSALE_TEST_TOKEN")
    monkeypatch.setenv("BSALE_TEST_TOKEN", "test")
    client = MagicMock()
    monkeypatch.setattr(prices, "build_company_client", lambda *args, **kwargs: client)

    def fetch(_, company, managed):
        assert conn.close.called
        lid, = managed
        return SimpleNamespace(lists={lid: SimpleNamespace(
            name="Sucursal", status="OK", rows=[(company, 31539, lid, 100, 1000 * company + lid)],
        )})

    source = MagicMock(side_effect=fetch)
    monkeypatch.setattr(prices, "fetch_company_prices", source)
    for company, lid in [(1, 2), (1, 3), (2, 3)]:
        assert labels.label_price_status(company, lid, USER)["ready"]
        assert labels.get_label_product(company, lid, "7802100006110", USER)["price"] == company * 1000 + lid
    assert source.call_count == 3 and not conn.commit.called
    monkeypatch.setattr(prices, "_now", lambda: NOW + timedelta(minutes=11))
    source.side_effect = RuntimeError("API offline")
    with pytest.raises(HTTPException) as exc:
        labels.export_price_list(1, 2, USER)
    assert exc.value.status_code == 503


def test_company_list_pair_must_be_managed(db):
    with pytest.raises(HTTPException) as exc:
        labels.get_label_product(1, 12, "123", USER)
    assert exc.value.status_code == 403
    db[1].execute.assert_not_called()
