"""Agregación P2: grupos adicionales, docs por cliente, sin inventar estados."""

from __future__ import annotations

import pytest

from backend.services.distribuidora import dispatch_plan_pwa_driver_read_service as svc


def test_build_client_index_merges_groups_and_docs(monkeypatch):
    monkeypatch.setattr(
        svc.map_svc,
        "get_delivery_map",
        lambda plan_id: {
            "summary": {"orders": 3},
            "stops": [
                {
                    "customer_key": "id:10",
                    "customer_id": 10,
                    "customer_name": "Cliente Dual",
                    "fantasy_name": "",
                    "address": "Calle 1",
                    "city": "Ancud",
                    "latitude": -41.8,
                    "longitude": -73.8,
                    "has_coordinates": True,
                    "coordinates_source": "dispatch_plan_orders.lat/lng",
                    "orders": [
                        {"oc_document_id": 100, "oc_number": 70001, "route_order": 0},
                        {"oc_document_id": 101, "oc_number": 70566, "route_order": 2},
                    ],
                    "units_count": 5,
                },
                {
                    "customer_key": "name:sin coords",
                    "customer_id": None,
                    "customer_name": "Sin Coords",
                    "fantasy_name": "",
                    "address": "X",
                    "city": "Achao",
                    "latitude": None,
                    "longitude": None,
                    "has_coordinates": False,
                    "coordinates_source": None,
                    "orders": [
                        {"oc_document_id": 200, "oc_number": 70002, "route_order": 3},
                    ],
                    "units_count": 1,
                },
            ],
        },
    )
    monkeypatch.setattr(
        svc.plan_svc,
        "get_picking_by_client",
        lambda plan_id: {
            "ready": True,
            "picking_id": 1,
            "version": 1,
            "clients": [
                {
                    "client_id": 10,
                    "client_name": "Cliente Dual",
                    "address": "Calle 1",
                    "city": "Ancud",
                    "phone": "911",
                    "observations": "",
                    "oc_document_id": 100,
                    "related_document_id": 500,
                    "document_number": 111,
                    "document_type": "Factura",
                    "document_total": 1000,
                    "payment_method": "Contado",
                    "route_order": 0,
                },
                {
                    "client_id": 10,
                    "client_name": "Cliente Dual",
                    "address": "Calle 1",
                    "city": "Ancud",
                    "phone": "911",
                    "observations": "",
                    "oc_document_id": 101,
                    "related_document_id": 501,
                    "document_number": 2792373,
                    "document_type": "Boleta",
                    "document_total": 2000,
                    "payment_method": "Crédito",
                    "route_order": 2,
                },
                {
                    "client_id": None,
                    "client_name": "Sin Coords",
                    "address": "X",
                    "city": "Achao",
                    "phone": "",
                    "observations": "Obs",
                    "oc_document_id": 200,
                    "related_document_id": 502,
                    "document_number": 222,
                    "document_type": "Boleta",
                    "document_total": 500,
                    "payment_method": "",
                    "route_order": 3,
                },
            ],
        },
    )
    monkeypatch.setattr(
        svc,
        "_list_document_assignments",
        lambda plan_id: [
            {
                "related_document_id": 500,
                "load_batch_id": 1,
                "load_batch_name": "Grupo 1",
                "load_batch_sort_order": 1,
                "oc_document_id": 100,
            },
            {
                "related_document_id": 501,
                "load_batch_id": 9,
                "load_batch_name": "Grupo adicional",
                "load_batch_sort_order": 99,
                "oc_document_id": 101,
            },
            {
                "related_document_id": 502,
                "load_batch_id": 2,
                "load_batch_name": "consolidado",
                "load_batch_sort_order": 3,
                "oc_document_id": 200,
            },
        ],
    )
    monkeypatch.setattr(
        svc,
        "_units_by_related_document",
        lambda ids: {500: 3.0, 501: 4.0, 502: 1.0},
    )
    monkeypatch.setattr(
        svc,
        "_client_commercial_by_ids",
        lambda ids: {10: {"rut": "11.111.111-1", "vendedor_master": None}},
    )

    bundle = svc._build_client_index(79)
    assert bundle["summary"]["clients"] == 2
    dual = next(c for c in bundle["clients"] if c["customer_key"] == "id:10")
    assert dual["document_count"] == 2
    assert dual["units_total"] == 7.0
    assert {g["name"] for g in dual["load_groups"]} == {"Grupo 1", "Grupo adicional"}
    assert "status" not in dual
    assert dual["has_coordinates"] is True
    assert dual["phone"] == "911"

    no_gps = next(c for c in bundle["clients"] if "sin coords" in c["customer_key"])
    assert no_gps["has_coordinates"] is False
    assert no_gps["phone"] == ""
    assert no_gps["document_count"] == 1

    monkeypatch.setattr(svc, "_visit_attention_by_customer", lambda _: {})
    cards = {card["customer_key"]: card for card in svc.list_clients_for_driver(79)["items"]}
    assigned = cards["id:10"]
    assert assigned["document_numbers"] == ["111", "2792373"]
    assert assigned["oc_numbers"] == ["70001", "70566"]
    assert (assigned["latitude"], assigned["longitude"]) == (-41.8, -73.8)
    assert assigned["route_order"] == 0
    assert next(iter(cards)) == "id:10"
    assert not {"search_text", "phone", "rut", "documents"}.intersection(assigned)
    assert cards["name:sin coords"]["latitude"] is None
    assert cards["name:sin coords"]["longitude"] is None

    listed = svc.list_clients_for_driver(79, q="2792373")
    assert listed["count"] == 1
    assert listed["items"][0]["client_name"] == "Cliente Dual"

    monkeypatch.setattr(
        svc.plan_svc,
        "compute_picking_products_for_related_documents",
        lambda plan_id, rels: [
            {
                "producto": "Prod A",
                "variante": "Prod A",
                "producto_variante": "Prod A",
                "product_id": 1,
                "variant_id": 2,
                "codigo_barras": "780",
                "unidades": 4,
                "cajas": 1,
                "units_per_box": 4,
                "sin_unidad_caja": False,
            }
        ],
    )
    # Probar la agregación del picking sin depender de tablas operativas locales.
    from backend.services.distribuidora import client_location_service, delivery_visit_service
    monkeypatch.setattr(svc, "_document_detail_lines", lambda _: [])
    monkeypatch.setattr(client_location_service, "enrich_client_location_fields", lambda value: value)
    monkeypatch.setattr(client_location_service, "schema_status", lambda: {"tables_ready": False})
    monkeypatch.setattr(delivery_visit_service, "schema_status", lambda: {"tables_ready": False})
    for name in ("get_active_visit_for_client", "get_latest_visit_for_client", "get_last_closed_visit_for_client"):
        monkeypatch.setattr(delivery_visit_service, name, lambda **_: None)
    ficha = svc.get_client_ficha_for_driver(79, "id:10")
    assert ficha["document_count"] == 2
    assert ficha["documents"][1]["document_number"] == 2792373
    assert ficha["documents"][1]["oc_number"] == 70566
    assert ficha["documents"][1]["products"][0]["cajas_equivalentes"] == 1
    assert ficha["client"]["facade_photo_placeholder"] is True
    assert ficha["client"]["rut"] == "11.111.111-1"
    assert "client_id" in ficha["client"]  # interno no se muestra en UI; sigue en API
    assert ficha["navigation"]["available"] is True
    assert ficha["navigation"]["destination_latitude"] == pytest.approx(-41.8)
    assert "destination=-41.8%2C-73.8" in ficha["navigation"]["google_maps_directions_url"]

    route = {"type": "LineString", "coordinates": [[-73, -41], [-73.8, -41.8]], "coverage": "full"}
    monkeypatch.setattr(svc, "_planned_route", lambda pid: route if pid == 79 else None)
    mapa = svc.get_map_for_driver(79, origin_lat=-41.8, origin_lng=-73.8)
    assert mapa["route_geometry"] == route
    assert mapa["count"] == 1
    assert mapa["markers"][0]["distance_m"] is not None
    assert mapa["device_location"]["tracking_persistent"] is False


def test_index_uses_active_orders_and_preserves_shared_invoice_references(monkeypatch):
    # Dos homónimos, una OC excluida todavía presente en el picking y una
    # factura consolidada que no debe duplicar importes ni unidades.
    stops = [
        {
            "customer_key": "id:1", "customer_id": 1, "customer_name": "Local",
            "multiple_addresses": True,
            "orders": [
                {"oc_document_id": 901, "oc_number": 1001, "route_order": 0},
                {"oc_document_id": 902, "oc_number": 1002, "route_order": 3},
            ],
        },
        {
            "customer_key": "id:2", "customer_id": 2, "customer_name": "Local",
            "orders": [{"oc_document_id": 903, "oc_number": 1003, "route_order": 1}],
        },
    ]
    common = {"client_name": "Local", "document_total": 1000, "route_order": 10}
    rows = [
        {**common, "client_id": 1, "oc_document_id": 901, "related_document_id": 10, "document_number": 220},
        {**common, "client_id": 1, "oc_document_id": 902, "related_document_id": 10, "document_number": 220},
        {**common, "client_id": 2, "oc_document_id": None, "related_document_id": 11, "document_number": 221},
        {**common, "client_id": 1, "oc_document_id": 999, "related_document_id": 12, "document_number": 222},
        {**common, "client_id": 3, "oc_document_id": 998, "related_document_id": 13, "document_number": 223},
        {**common, "client_id": 1, "oc_document_id": 903, "related_document_id": 14, "document_number": 224},
        {**common, "client_id": 1, "oc_document_id": None, "related_document_id": 15, "document_number": 225},
    ]
    monkeypatch.setattr(svc.map_svc, "get_delivery_map", lambda _: {"stops": stops})
    monkeypatch.setattr(svc.plan_svc, "get_picking_by_client", lambda _: {"ready": True, "clients": rows})
    monkeypatch.setattr(svc, "_list_document_assignments", lambda _: [
        {"related_document_id": 11, "oc_document_id": 903},
        {"related_document_id": 12, "oc_document_id": 901},  # no anula el vínculo 999 explícito
    ])
    monkeypatch.setattr(svc, "_units_by_related_document", lambda ids: {i: 4 for i in ids})
    monkeypatch.setattr(svc, "_client_commercial_by_ids", lambda _: {})
    monkeypatch.setattr(svc, "_visit_attention_by_customer", lambda _: {})

    first, second = svc._build_client_index(1)["clients"]
    assert first["customer_key"] == "id:1" and second["customer_key"] == "id:2"
    assert first["route_order"] == 0 and second["route_order"] == 1
    assert first["amount_total"] == 1000 and first["units_total"] == 4
    assert first["document_count"] == 1
    assert first["documents"][0]["oc_numbers"] == ["1001", "1002"]
    assert "varias direcciones" in first["observations"]
    assert "no coincide" in second["observations"]
    assert [d["document_number"] for d in second["documents"]] == [221]
    assert svc.list_clients_for_driver(1, q="1002")["items"][0]["oc_numbers"] == ["1001", "1002"]
    assert svc.list_clients_for_driver(1, q="222")["items"] == []

    stops.clear()
    assert svc.list_clients_for_driver(1)["items"] == []
