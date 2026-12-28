import assert from "node:assert/strict"
import { describe, it } from "node:test"
import {
  extractNextStaticAssets,
  normalizeClientCards,
} from "./clients-list-safe.ts"

describe("clients-list-safe", () => {
  it("omite filas sin customer_key (snapshot corrupto)", () => {
    const { items, skipped } = normalizeClientCards([
      null,
      { client_name: "Sin key" },
      { customer_key: "id:1", client_name: "OK", document_count: 2 },
      "x",
    ])
    assert.equal(items.length, 1)
    assert.equal(items[0].customer_key, "id:1")
    assert.equal(items[0].document_count, 2)
    assert.equal(skipped, 3)
  })

  it("extrae chunks /_next/static del HTML de ruta", () => {
    const html = `<!doctype html><script src="/_next/static/chunks/app/despachos/clientes/page-abc.js"></script>
<link rel="stylesheet" href="/_next/static/css/app.css"/>
<script src="https://cdn.example/x.js"></script>`
    const assets = extractNextStaticAssets(html)
    assert.deepEqual(assets.sort(), [
      "/_next/static/chunks/app/despachos/clientes/page-abc.js",
      "/_next/static/css/app.css",
    ])
  })
})

import {
  callablePhone, distanceTo, isIncident, isManaged, localLabel,
  matchesStop, nextStop, numberStops, orderedStops, routeRecords, stopLabel,
} from "./driver-route.ts"

describe("recorrido del chofer", () => {
  const a = { customer_key: "a", route_order: 0, has_coordinates: false }
  const b = { customer_key: "b", route_order: 1, latitude: -41.1, longitude: -73.2 }
  const c = { customer_key: "c", route_order: 4, latitude: -41.2, longitude: -73.3 }
  const origin = { lat: -41.2, lng: -73.3 }
  const operation = { userId: "x", planId: 4, customerKey: "a", op_type: "complete_delivery",
    status: "pending", updated_at: "2026-01-02T00:00:00Z", server_confirmed: false }

  it("cuenta el cero aunque esté en la lista sin GPS y conserva orden de planes que empiezan en 1", () => {
    const map = numberStops([c, b], [a])
    const missing = numberStops([a], [c, b])
    const rows = orderedStops([...map, ...missing])
    assert.deepEqual(rows.map(({c}) => stopLabel(c)), [1, 2, 5])
    assert.equal(nextStop(rows, new Map()).customer_key, "a")
    assert.equal(numberStops([b])[0].route_order, 1)
    assert.equal(stopLabel({route_order: null}), null)
    assert.equal(a.route_order, 0)
  })

  it("no renumera al filtrar o cambiar a cercanía y vuelve al orden planificado", () => {
    const route = numberStops([b, a, c])
    const near = orderedStops(route, origin)
    assert.deepEqual(near.map(({c}) => stopLabel(c)), [5, 2, 1])
    assert.equal(near[0].distance_m, 0)
    assert.equal(stopLabel(near.filter(({c}) => c.customer_key === "b")[0].c), 2)
    assert.equal(nextStop(orderedStops(route), new Map()).customer_key, "a")
  })

  it("prioriza retomar la atención y excluye los cierres parciales y no entregados", () => {
    const rows = orderedStops(numberStops([a, b, {...c, attention_status:"in_progress"}]))
    assert.equal(nextStop(rows, new Map()).customer_key, "c")
    const closed = ["partial", "completed", "not_delivered"].map(visit_status => ({ ...b, visit_status }))
    assert.equal(closed.filter(isManaged).length, 3)
    assert.equal(closed.filter(isIncident).length, 2)
    assert.equal(nextStop(orderedStops(closed), new Map()), null)
  })

  it("no ofrece repetir entregas por enviar, en conflicto ni en proceso de envío", () => {
    for (const status of ["pending", "conflict", "syncing", "failed_needs_action"]) {
      const records = routeRecords([{...operation, status}], "x", 4)
      assert.equal(nextStop(orderedStops(numberStops([a, b])), records).customer_key, "b")
      assert.doesNotMatch(localLabel(records.get("a")), /Confirmad/)
    }
  })

  it("aísla registros por despacho y cuenta", () => {
    assert.equal(routeRecords([operation], "y", 4).size, 0)
    assert.equal(routeRecords([operation], "x", 5).size, 0)
  })

  it("usa la confirmación solo cuando la descarga es anterior", () => {
    const ack = {...operation, server_confirmed:true, status:"synced"}
    assert.equal(routeRecords([ack], "x", 4).size, 0)
    assert.equal(routeRecords([ack], "x", 4, "2026-01-03").size, 0)
    assert.match(localLabel(routeRecords([ack], "x", 4, "2026-01-01").get("a")), /Confirmad/)
    assert.equal(routeRecords([ack, operation], "x", 4, "2026-01-01").get("a").status, "pending")
  })

  it("busca sin red por OC, folio y texto sin tildes, incluso con descargas antiguas", () => {
    const { items } = normalizeClientCards([{...a, city: "Chiloé", document_numbers:[111,"111", null],
      oc_numbers:["0021", null, {}]}, b])
    assert.deepEqual(items[0].document_numbers, ["111"])
    for (const q of ["111", "0021", " CHILOE "]) assert.equal(matchesStop(items[0], q), true)
    assert.equal(matchesStop(items[1], "0021"), false)
  })

  it("no calcula distancias con coordenadas ficticias ni llama a teléfonos vacíos", () => {
    for (const invalid of [a, {...c, latitude:91}, {...c, latitude:0, longitude:0}]) {
      assert.equal(distanceTo(invalid, origin), null)
    }
    for (const raw of ["0", " 000 ", "", null, "N/A"]) assert.equal(callablePhone(raw), null)
    assert.equal(callablePhone("+56 (9) 1234-5678"), "+56912345678")
  })
})
