"""Pruebas del alta de Etiquetas con transacciones y emisión de invitaciones simuladas."""

from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

from backend.auth import user_admin_access as access
from backend.services.user_admin import service as svc


@pytest.fixture
def admin(monkeypatch):
    monkeypatch.setenv("AUTH_OWNER_USER_IDS", "1")
    monkeypatch.setenv("AUTH_USER_ADMIN_EMAILS", "admin@example.invalid")
    monkeypatch.setattr(svc, "get_connection", MagicMock())
    monkeypatch.setattr(svc, "record_auth_event", MagicMock())
    monkeypatch.setattr(svc, "get_user", MagicMock(return_value={"id": 8}))
    monkeypatch.setattr(svc, "hash_password", MagicMock(return_value="test-hash"))
    return {"id": 2, "role": "adm", "email": "admin@example.invalid"}


def _payload(actor):
    return dict(
        actor=actor, email="super@example.invalid", nombre_usuario="Supermercado",
        role="etiquetas", company_ids=[3], apps=["erp"], profiles=[],
        office_scopes=[{"company_id": 3, "office_id": 3}], invite=True, password=None,
    )


def test_labels_require_authorized_admin(admin):
    assert access.can_assign_role(admin, "etiquetas")
    assert not access.can_assign_role({**admin, "email": "otro@example.invalid"}, "etiquetas")
    labels = {**admin, "role": "etiquetas"}
    assert not access.can_view_user_admin(labels)
    assert not access.can_mutate_user_admin(labels)
    with pytest.raises(HTTPException) as err:
        svc.create_user(**_payload(labels))
    assert err.value.status_code == 403
    svc.get_connection.assert_not_called()


@pytest.mark.parametrize("invalid", [
    {"company_ids": []}, {"company_ids": [1, 3]}, {"company_ids": [2]},
    {"apps": None}, {"apps": []}, {"apps": ["erp", "pwa"]}, {"apps": ["pwa"]},
    {"profiles": ["supervisor"]}, {"office_scopes": None}, {"office_scopes": []},
    {"office_scopes": [{"company_id": 3, "office_id": 4}]},
    {"office_scopes": [{"company_id": 2, "office_id": 3}]},
    {"office_scopes": [{"company_id": 3, "office_id": x} for x in (3, 4)]},
])
def test_labels_require_exact_scope(admin, invalid):
    with pytest.raises(HTTPException) as err:
        svc.create_user(**{**_payload(admin), **invalid})
    assert err.value.status_code == 400
    svc.get_connection.assert_not_called()


@pytest.mark.parametrize("invite", [True, False])
def test_labels_created_with_only_supermarket(admin, monkeypatch, invite):
    conn = svc.get_connection.return_value
    cur = conn.cursor.return_value
    cur.fetchone.side_effect = [None, (8,), (1,)]
    cur.fetchall.return_value = [(3,)]
    monkeypatch.setattr(svc, "_table_exists", lambda *_: True)
    issue = MagicMock(return_value={"purpose": "invite"})
    monkeypatch.setattr(svc, "_create_password_token", issue)
    body = _payload(admin)
    if not invite:
        body.update(invite=False, password="mock-only-password")
    result = svc.create_user(**body)
    inserts = {
        sql.split()[2]: values
        for (sql, values), _ in cur.execute.call_args_list
        if sql.lstrip().startswith("INSERT INTO")
    }
    assert inserts["bsale.users"][2] == "etiquetas"
    assert inserts["app.user_companies"] == (8, 3)
    assert inserts["app.user_apps"] == (8, "erp")
    assert inserts["app.user_offices"] == (8, 3, 3)
    assert "app.user_operational_profiles" not in inserts
    conn.commit.assert_called_once()
    if invite:
        issue.assert_called_once_with(cur, user_id=8, purpose="invite", created_by=2)
        assert result["delivery"] == {"purpose": "invite"}
    else:
        issue.assert_not_called()
        assert "delivery" not in result


@pytest.mark.parametrize("old,change", [
    ("operativo", {"role": "ETIQUETAS "}),
    ("etiquetas", {"role": "operativo"}),
    ("etiquetas", {"role": "gerencia"}),
    ("etiquetas", {"company_ids": [1, 3]}),
    ("etiquetas", {"office_scopes": []}),
    ("etiquetas", {"apps": ["pwa"]}),
    ("etiquetas", {"profiles": ["chofer"]}),
    ("etiquetas", {"email": "otro@example.invalid"}),
])
def test_labels_reject_conversion_or_scope_edit_even_for_owner(admin, old, change):
    conn = svc.get_connection.return_value
    cur = conn.cursor.return_value
    cur.fetchone.return_value = ("super@example.invalid", old, True, "Supermercado")
    with pytest.raises(HTTPException) as err:
        svc.update_user(actor={"id": 1, "role": "gerencia"}, user_id=8, **change)
    assert err.value.status_code == 403
    assert cur.execute.call_count == 1
    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()


@pytest.mark.parametrize("active", [False, True])
def test_labels_name_and_activation_keep_scope(admin, monkeypatch, active):
    conn = svc.get_connection.return_value
    cur = conn.cursor.return_value
    cur.fetchone.side_effect = [
        ("super@example.invalid", "etiquetas", not active, "Supermercado"),
        (not active, "etiquetas"),
    ]
    monkeypatch.setattr(svc, "_column_exists", lambda *_: True)
    svc.update_user(actor=admin, user_id=8, nombre_usuario="Sala", active=active)
    writes = [(sql, args) for (sql, args), _ in cur.execute.call_args_list
              if not sql.strip().startswith("SELECT")]
    assert writes[0][1] == ["Sala", active, 8]
    assert all("UPDATE bsale.users" in sql for sql, _ in writes)
    assert any("token_version" in sql for sql, _ in writes) == (not active)
    conn.commit.assert_called_once()
