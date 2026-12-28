import assert from "node:assert/strict"
import { describe, it } from "node:test"
import { buildResultadoSummary, deliveryShortages } from "./resultado-summary.ts"

// Datos sintéticos en unidades de prueba de cobranza.
describe("buildResultadoSummary partial closed visit", () => {
  it("resume docs, líneas, cobranza y observaciones sin exigir firma", () => {
    const s = buildResultadoSummary({
      docs: [
        {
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
    assert.ok(s.compactLines.some((l) => /parciales/.test(l)))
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
