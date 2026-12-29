import assert from "node:assert/strict"
import { describe, it } from "node:test"
import { buildResultadoSummary, deliveryShortages, reportClientName, reportMatchesClient } from "./resultado-summary.ts"

// Datos sintéticos en unidades de prueba de cobranza.
describe("buildResultadoSummary partial closed visit", () => {
  it("resume docs, líneas, cobranza y observaciones sin exigir firma", () => {
    const s = buildResultadoSummary({
      docs: [
        {
          id: 1,
          related_document_id: 20,
          document_type: "Factura",
          document_number: 1,
          result_status: "partial",
          document_total: 3,
        },
      ],
      lines: [
        { product_name: "A", planned_units: 4, delivered_units: 4 },
        { product_name: "B", planned_units: 2, delivered_units: 1 },
      ],
      collections: [
        { method: "cash", declared_amount: 1, document_result_id: 1 },
        { method: "pending", declared_amount: 2, document_result_id: 1 },
      ],
      deliveryObservations: "Quedaron 2 cajas pendientes",
      conformity: null,
    })
    assert.equal(s.docCount, 1)
    assert.equal(s.lineCount, 2)
    assert.equal(s.collectionCount, 2)
    assert.equal(s.hasConformity, false)
    assert.equal(s.conformityLabel, null)
    assert.match(s.deliveryObservations || "", /2 cajas/)
    assert.deepEqual(s.compactLines.slice(0, 1), [
      "Factura 1 · Total del documento $3 · Entrega parcial · Efectivo · Pago pendiente",
    ])
    assert.doesNotMatch(s.compactLines.join(" "), /Líneas|parciales|no entregadas/)
    assert.ok(s.compactLines.some((l) => /Observaciones de entrega/.test(l)))
    assert.equal(s.compactLines.some((l) => /Conformidad:/.test(l)), false)
  })

  it("conserva firma histórica cuando existe evidencia real", () => {
    const s = buildResultadoSummary({
      docs: [],
      lines: [],
      collections: [],
      conformity: {
        receptor_name: "Receptor ficticio QA",
        refused: false,
        invalidated_at: null,
        signed_at: "2026-01-01T12:00:00Z",
        signature_object_key: "sig/k",
      },
    })
    assert.equal(s.hasConformity, true)
    assert.match(s.conformityLabel || "", /Receptor ficticio QA/)
  })
})

it("asocia faltantes al folio correcto y omite líneas completas o sin registro", () => {
  const docs = [{ id: 2, document_number: 81 }, { id: 1, document_number: 80 }]
  const lines = [
    { document_result_id: 1, planned_units: 3, delivered_units: 3 },
    { document_result_id: 2, planned_units: 2.5, delivered_units: 1, product_name: "A",
      undelivered_reason: "damaged", undelivered_note: "Envase abierto" },
    { document_result_id: 1, planned_units: 2, delivered_units: 0, product_name: "B" },
    { document_result_id: 2, planned_units: 7, delivered_units: null },
  ]
  const diff = deliveryShortages(docs, lines)
  assert.equal(diff.length, 2)
  assert.deepEqual(diff[0], { product:"A", folio:81, planned:2.5, delivered:1, missing:1.5, reason:"damaged", note:"Envase abierto" })
  assert.equal(diff[1].folio, 80)
  assert.equal(diff[1].missing, 2)
})

it("espera la ficha de esta visita y usa el nombre del local o su razón social", () => {
  const stop = { customer_key: "id:2", fantasy_name: " Almacén Demo ", client_name: "Demo SpA" }
  assert.equal(reportClientName("id:1", stop), null)
  assert.equal(reportClientName("id:2", {}), null)
  assert.equal(reportClientName("id:2", { ...stop, client_name: "Cliente", fantasy_name: "" }), null)
  assert.equal(reportClientName("id:2", stop), "Almacén Demo")
  assert.equal(reportClientName("id:2", { ...stop, fantasy_name: "Sin nombre" }), "Demo SpA")
})

it("muestra total de cada folio y solo su forma de pago sin inferir cantidades", () => {
  const summary = buildResultadoSummary({
    docs: [
      { id: 2, related_document_id: 8, document_type: "Boleta electrónica", document_number: 20, document_total: 2500, result_status: "partial" },
      { id: 3, related_document_id: 9, document_type: "Factura", document_number: 30, document_total: 4600, result_status: "full" },
    ],
    collections: [
      { document_result_id: 3, method: "cash" },
      { document_result_id: 2, method: "pending" },
      { document_result_id: 1, method: "transfer_declared" },
    ],
  })
  assert.deepEqual(summary.compactLines, [
    "Boleta 20 · Total del documento $2.500 · Entrega parcial · Pago pendiente",
    "Factura 30 · $4.600 · Entrega completa · Efectivo",
  ])
})

it("rechaza una copia vieja sin nombre y el reporte de otra parada", () => {
  const local = "Local Demo"
  assert.equal(reportMatchesClient("🟢\n🏪 Cliente · Factura 2", local), false)
  assert.equal(reportMatchesClient("🟢\n🏪 Local Demo Sur · Factura 2", local), false)
  assert.equal(reportMatchesClient("🟢\n🏪 Local Demo · Boleta 1", local), true)
  assert.equal(reportMatchesClient("🟢\n🏪 Local Demo\n🧾 Factura 2", local), true)
})
