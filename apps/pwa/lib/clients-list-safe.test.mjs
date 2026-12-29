import assert from "node:assert/strict"
import { describe, it } from "node:test"
import {
  clientSalesSummary, driverObservations, extractNextStaticAssets,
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

  it("busca sin red solo por folio de venta y texto sin tildes, incluso con descargas antiguas", () => {
    const { items } = normalizeClientCards([{...a, city: "Chiloé", document_count:1, document_numbers:[111,"111", null],
      oc_numbers:["0021", null, {}]}, b])
    assert.deepEqual(items[0].document_numbers, ["111"])
    for (const q of ["111", " CHILOE "]) assert.equal(matchesStop(items[0], q), true)
    assert.equal(matchesStop(items[0], "0021"), false)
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

import { destinationLink, stopNames } from "./driver-route.ts"

describe("ubicar al cliente", () => {
  const local = { client_name: "Empresa de prueba", fantasy_name: "Café del Sur", city: "Quellón",
    address: "Calle de prueba 87", document_count: 1, document_numbers: ["874"], oc_numbers: ["986"], customer_key: "demo" }

  it("distingue el nombre del local de la razón social y evita duplicarla", () => {
    assert.deepEqual(stopNames(local), { title: "Café del Sur", subtitle: "Empresa de prueba" })
    assert.equal(stopNames({ ...local, fantasy_name: "  EMPRESA DE PRUEBA " }).subtitle, "")
    assert.equal(stopNames({ ...local, fantasy_name: "0" }).title, local.client_name)
  })

  it("combina palabras de local y dirección, sin consultar números de órdenes", () => {
    const [card] = normalizeClientCards([local]).items
    for (const q of ["cafe  quellon", "87 sur", "folio 874", "factura 874", "boleta N° 874"]) assert.ok(matchesStop(card, q))
    for (const q of ["OC 874", "OC N° 986", "986", "folio 986", "quellon norte"]) assert.ok(!matchesStop(card, q))
  })

  it("navega por coordenadas del local y solo muestra el punto para Melinka", () => {
    const point = { ...local, has_coordinates:true, latitude:-42, longitude:-73 }
    const nav = destinationLink(point)
    assert.equal(new URL(nav.href).searchParams.get("destination"), "-42,-73")
    assert.equal(nav.label, "Cómo llegar")
    const island = destinationLink({ ...point, city:"Melinka" })
    assert.equal(island.label, "Ver ubicación")
    assert.equal(new URL(island.href).searchParams.get("query"), "-42,-73")
  })

  it("sin GPS válido busca solo la dirección y nunca usa la ciudad sola", () => {
    for (const coords of [{has_coordinates:false}, {has_coordinates:true,latitude:0,longitude:-73},
         {has_coordinates:true, latitude:-41, longitude:0}, {has_coordinates:true,latitude:NaN,longitude:-73}]) {
      const nav = destinationLink({ ...local,...coords })
      assert.equal(nav.gps,false)
      assert.equal(new URL(nav.href).searchParams.get("query"), local.address + ", " + local.city)
      assert.equal(destinationLink({ ...local, ...coords, address: "Sin dirección" }), null)
    }
  })

  it("habilita solo teléfonos chilenos completos", () => {
    for (const raw of ["123", "0", "9 000", "sin número", "123456789", "+56", "999999999 x10"]) {
      assert.equal(callablePhone(raw), null)
    }
    for (const raw of ["912345678", "56 9 1234 5678", "+56 (9) 1234-5678"]) {
      assert.equal(callablePhone(raw), "+56912345678")
    }
  })
})

describe("documentos de venta del cliente", () => {
  const item = { customer_key: "local", document_count: 1, document_numbers: [120], amount_total: "3900", oc_numbers: ["990"] }
  const invoice = { related_document_id: 25, document_type: "Factura", document_number: 120, document_total: 3900, products: [], product_count: 0 }
  const receipt = { ...invoice, related_document_id: 26, document_type: "Boleta", document_total: 1800 }

  it("sin picking oculta importes y folios internos aunque haya números en la copia", () => {
    const [row] = normalizeClientCards([item], false).items
    assert.equal(row.amount_total, null)
    assert.deepEqual(row.document_numbers, [])
    assert.equal(matchesStop(row, "120"), false)
    assert.equal(matchesStop(row, "990"), false)
    assert.equal(normalizeClientCards([item], true).items[0].amount_total, 3900)
  })

  it("sin folios válidos o si faltan documentos evita presentar un total parcial", () => {
    for (const change of [{document_count: 0}, {document_numbers: [null, 0, "OC 990", -1]}, {document_count:2}, {amount_total:-100}]) {
      assert.equal(normalizeClientCards([{...item, ...change}], true).items[0].amount_total, null)
    }
    assert.equal(normalizeClientCards([{...item, amount_total:0}], true).items[0].amount_total, 0)
  })

  it("muestra dos documentos distintos aun si tienen igual folio y no llegaron las líneas", () => {
    const { sales, amount } = clientSalesSummary([invoice, receipt], 2)
    assert.equal(sales.length, 2)
    assert.deepEqual(sales.map(s => s.amount), [3900,1800])
    assert.equal(amount, 5700)
  })

  it("omite la orden, no suma duplicados ni toma un subtotal por el total definitivo", () => {
    const oc = { ...invoice, related_document_id: null, document_type: "OC", document_number: 990, document_total: 99000 }
    for (const docs of [[invoice, oc], [invoice, invoice], [invoice], [invoice, {...receipt, document_total: null}]]) {
      const result = clientSalesSummary(docs, 2)
      assert.equal(result.amount, null)
      assert.deepEqual(result.sales.filter(s => s.amount != null), [{doc:invoice, amount:3900}])
    }
    assert.deepEqual(clientSalesSummary([oc], 1), { sales: [], amount: null })
  })

  it("mantiene los avisos de dirección y de cliente junto a las indicaciones de entrega", () => {
    const msg = driverObservations("El cliente del documento no coincide con la OC. Consulta a despacho. Hay varias direcciones en las OC. Confirma el destino antes de entregar. Portón azul.")
    assert.match(msg, /otro cliente/)
    assert.match(msg, /varias direcciones/)
    assert.match(msg, /Portón azul/)
    assert.doesNotMatch(msg, /\bOC\b/)
  })
})
