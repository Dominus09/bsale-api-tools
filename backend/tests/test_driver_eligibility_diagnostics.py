"""Diagnóstico de elegibilidad de chofer (sin ampliar permisos)."""

from unittest.mock import MagicMock

from backend.auth.multiapp import APP_ERP, APP_PWA, MultiAppScope
from backend.services.distribuidora import dispatch_plan_driver_service as svc


def test_operativo_without_pwa_is_not_eligible(monkeypatch):
    cur = MagicMock()
    cur.fetchone.return_value = (15, "chofer1@quillotana.cl", "operativo", True, "Claudio")
    cur.description = [("id",), ("email",), ("role",), ("active",), ("nombre_usuario",)]
    monkeypatch.setattr(
        svc,
        "load_multiapp_scope",
        lambda _uid: MultiAppScope(
            tables_ready=True,
            apps_rows_present=True,
            apps=frozenset({APP_ERP}),
            profiles=frozenset(),
        ),
    )
    ok, missing = svc._eligibility_from_scope(
        {"id": 15, "active": True},
        MultiAppScope(
            tables_ready=True,
            apps_rows_present=True,
            apps=frozenset({APP_ERP}),
            profiles=frozenset(),
        ),
    )
    assert ok is False
    assert "pwa_required" in missing
    assert "chofer_profile_required" in missing


def test_pwa_chofer_eligible():
    ok, missing = svc._eligibility_from_scope(
        {"id": 15, "active": True},
        MultiAppScope(
            tables_ready=True,
            apps_rows_present=True,
            apps=frozenset({APP_PWA}),
            profiles=frozenset({"chofer"}),
        ),
    )
    assert ok is True
    assert missing == []


def test_office_filter_rejects_wrong_company_pair():
    """Chofer con Bodega Central (3,1) no aparece si el UI filtra Minimarkets (1,1)."""
    ok, missing = svc._eligibility_from_scope(
        {"id": 16, "active": True},
        MultiAppScope(
            tables_ready=True,
            apps_rows_present=True,
            apps=frozenset({APP_PWA}),
            profiles=frozenset({"chofer"}),
            company_ids=(3,),
            offices=frozenset({(3, 1)}),
        ),
        company_id=1,
        office_id=1,
    )
    assert ok is False
    assert "company_not_allowed" in missing
    assert "office_not_allowed" not in missing


def test_spa_bodega_central_eligible():
    ok, missing = svc._eligibility_from_scope(
        {"id": 16, "active": True},
        MultiAppScope(
            tables_ready=True,
            apps_rows_present=True,
            apps=frozenset({APP_PWA}),
            profiles=frozenset({"chofer"}),
            company_ids=(3,),
            offices=frozenset({(3, 1)}),
        ),
        company_id=3,
        office_id=1,
    )
    assert ok is True
    assert missing == []


def test_excluded_accounts_can_still_manage_plans(monkeypatch):
    monkeypatch.delenv("DISPATCH_EXCLUDED_DRIVER_USER_IDS", raising=False)
    scope = MultiAppScope(
        tables_ready=True,
        apps_rows_present=True,
        apps=frozenset({APP_ERP, APP_PWA}),
        profiles=frozenset({"chofer", "supervisor"}),
    )
    for uid in (1, 2, 15):
        user = {"id": uid, "active": True, "role": "gerencia", "nombre_usuario": "Mismo nombre"}
        assert svc.can_assign_dispatch_driver(user)
        ok, missing = svc._eligibility_from_scope(user, scope)
        if uid == 15:
            assert ok and not missing
        else:
            assert not ok and missing == ["driver_assignment_excluded"]


def test_driver_exclusions_configurable_by_user_id(monkeypatch):
    monkeypatch.setenv("DISPATCH_EXCLUDED_DRIVER_USER_IDS", " 19, 21,19 ")
    assert svc._excluded_driver_user_ids() == {19, 21}
    monkeypatch.setenv("DISPATCH_EXCLUDED_DRIVER_USER_IDS", "")
    assert not svc._excluded_driver_user_ids()
    monkeypatch.setenv("DISPATCH_EXCLUDED_DRIVER_USER_IDS", "error,0")
    assert svc._excluded_driver_user_ids() == {1, 2}
