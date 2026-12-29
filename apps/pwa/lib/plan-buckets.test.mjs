import assert from "node:assert/strict"
import { describe, it } from "node:test"
import {
  bucketPlanDate,
  partitionPlansByDate,
  planDateYmd,
} from "./plan-buckets.ts"

describe("plan-buckets America/Santiago", () => {
  it("normaliza planning_date", () => {
    assert.equal(planDateYmd("2026-11-10"), "2026-11-10")
    assert.equal(planDateYmd("2026-11-10T15:00:00Z"), "2026-11-10")
    assert.equal(planDateYmd(null), null)
  })

  it("clasifica hoy / próximos / historial", () => {
    const today = "2026-11-10"
    assert.equal(bucketPlanDate("2026-11-10", today), "today")
    assert.equal(bucketPlanDate("2026-11-11", today), "upcoming")
    assert.equal(bucketPlanDate("2026-11-09", today), "history")
  })

  it("particiona sin promover historial a hoy", () => {
    const items = [
      { id: 1, planning_date: "2026-11-09" },
      { id: 2, planning_date: "2026-11-10" },
      { id: 3, planning_date: "2026-11-12" },
      { id: 4, planning_date: "2026-11-10" },
    ]
    const p = partitionPlansByDate(items, "2026-11-10")
    assert.deepEqual(
      p.today.map((x) => x.id).sort(),
      [2, 4],
    )
    assert.deepEqual(
      p.upcoming.map((x) => x.id),
      [3],
    )
    assert.deepEqual(
      p.history.map((x) => x.id),
      [1],
    )
  })
})

import { planLoadLabel, planDocumentAmount, mapDocumentAmount } from "./plan-buckets.ts"
it("distingue facturación previa y picking sin depender del estado del plan", () => {
  assert.equal(planLoadLabel({ amounts_basis: "document_total_with_tax", document_count: 2 }), "Picking pendiente")
  assert.equal(planLoadLabel({ amounts_basis: "picking_document_total_with_tax", document_count: 0 }), "Picking pendiente")
  assert.equal(planLoadLabel({ departure: { version: null }, document_count: 2 }), "Picking pendiente")
  assert.equal(planLoadLabel({ amounts_basis: "picking_document_total_with_tax", document_count: 2 }), "Monto del picking")
  assert.equal(planLoadLabel({ departure: { version: 3 }, document_count: 2 }), "Picking v3")
})

it("el resumen del chofer usa solo el total con impuestos de documentos del picking", () => {
  const plan = { document_count: 2, amount_total: "12600", amounts_basis: "picking_document_total_with_tax" }
  assert.equal(planDocumentAmount(plan), 12600)
  assert.equal(planDocumentAmount({ ...plan, amounts_basis: "order_total" }), null)
  assert.equal(planDocumentAmount({ ...plan, amounts_basis: "document_total_with_tax" }), null)
  assert.equal(planDocumentAmount({ ...plan, departure: { version: null } }), null)
  assert.equal(planDocumentAmount({ ...plan, document_count: 0 }), null)
  assert.equal(mapDocumentAmount({ document_count: 0, amount_total: 5600 }), null)
  assert.equal(mapDocumentAmount({ document_count: 1, amount_total: 0 }), 0)
  assert.equal(mapDocumentAmount({ document_count: 1, amount_total: -20 }), null)
})
