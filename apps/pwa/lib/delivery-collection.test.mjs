import assert from "node:assert/strict"
import { describe, it } from "node:test"
import {
  isDeclarativeCollection,
  confirmedPayment,
  paymentCards,
  paymentMethodLabel,
  validatePaymentMethod,
  validateMixedPayments,
  sumDeclared,
  pendingBalance,
} from "./delivery-collection.ts"

describe("delivery-collection declarative", () => {
  it("valida métodos operativos sin montos", () => {
    assert.equal(validatePaymentMethod("cash"), null)
    assert.equal(validatePaymentMethod("cash_and_transfer"), null)
    assert.equal(validatePaymentMethod("check_declared"), null)
    assert.equal(validatePaymentMethod("pending"), null)
    assert.match(validatePaymentMethod("transfer_verified") || "", /Seleccione/)
    assert.match(validatePaymentMethod("credit") || "", /Seleccione/)
    assert.match(validatePaymentMethod("") || "", /Seleccione/)
  })

  it("etiquetas legibles", () => {
    assert.equal(paymentMethodLabel("cash"), "Efectivo")
    assert.equal(paymentMethodLabel("cash_and_transfer"), "Efectivo + transferencia")
    assert.equal(paymentMethodLabel("check_declared"), "Cheque recibido")
    assert.equal(paymentMethodLabel("not_applicable"), "Sin cobro / No aplica")
  })

  it("detecta filas declarativas (sin monto)", () => {
    assert.equal(isDeclarativeCollection({ method: "cash", declared_amount: null }), true)
    assert.equal(isDeclarativeCollection({ method: "cash", declared_amount: 1000 }), false)
  })
})

describe("delivery-collection mixed payments (legado)", () => {
  it("acepta cash + pending", () => {
    const rows = [
      { key: "1", method: "cash", amount: "1", note: "" },
      { key: "2", method: "pending", amount: "2", note: "" },
    ]
    assert.equal(validateMixedPayments(3, rows), null)
    assert.equal(sumDeclared(rows), 3)
    assert.equal(pendingBalance(3, rows), 0)
  })

  it("rechaza suma sobre el total", () => {
    const rows = [
      { key: "1", method: "cash", amount: "2", note: "" },
      { key: "2", method: "pending", amount: "2", note: "" },
    ]
    assert.match(validateMixedPayments(3, rows) || "", /suma|supera/i)
  })
})

describe("Cobranza por folio", () => {
  const docs = [
    { related_document_id: 42, document_type: "Factura", document_number: 15, document_total: 3, payment_method: "Cheque" },
    { related_document_id: 43, document_type: "Boleta", document_number: 16, document_total: 4 },
  ]
  const results = [
    { id: 16, related_document_id: 43, result_status: "partial" },
    { id: 15, related_document_id: 42, result_status: "full" },
  ]

  it("identifica los dos tipos de folio sin sugerir ni copiar un pago desde la orden", () => {
    const [first, next] = paymentCards(docs, results, [], new Map())
    assert.equal("expected" in first, false)
    assert.equal(first.label, "Factura 15")
    assert.equal(next.label, "Boleta 16")
    assert.equal(first.done, false)
    assert.equal(next.done, false)
    const saved = paymentCards(docs, results, [{ document_result_id: 15, method: "check_declared" }], new Map([[16, "pending"]]))
    assert.deepEqual(saved.map((d) => d.methods), [["check_declared"], ["pending"]])
    assert.deepEqual(saved.map((d) => d.done), [true, true])
    assert.deepEqual(saved.map((d) => d.total), [3, 4])
  })

  it("no autoriza cobros sobre una orden o una venta sin monto final", () => {
    for (const invalid of [
      { document_type: "OC" }, { document_total: null, oc_total: 5000 }, { relation_source: "probable_match" },
    ]) {
      const [card] = paymentCards([{ ...docs[0], ...invalid }], [results[1]], [], new Map())
      assert.equal(card.total, null)
      assert.equal(card.done, false)
      assert.equal(card.resultId, null)
    }
  })

  it("no exige pago por folios sin entrega ni omite un pago anterior contradictorio", () => {
    for (const result_status of ["none", "skipped"]) {
      const visits = [{ ...results[0], result_status }, results[1]]
      const [, second] = paymentCards(docs, visits, [], new Map())
      assert.equal(second.done, true)
      assert.deepEqual(second.methods, [])
      const [, conflict] = paymentCards(docs, visits, [{ document_result_id: 16, method: "cash" }], new Map())
      assert.equal(conflict.mismatch, true)
      assert.equal(conflict.done, false)
    }
  })

  it("ignora cobros ajenos y no permite sustituir verificados ni cobros con montos", () => {
    for (const row of [{ method: "transfer_verified" }, { method: "cash", declared_amount: 1 }]) {
      const cards = paymentCards(docs, results, [
        { document_result_id: 15, ...row }, { document_result_id: 17, method: "pending" },
      ], new Map([[15, "pending"]]))
      assert.equal(cards[0].locked, true)
      assert.deepEqual(cards[0].methods, [row.method])
      assert.equal(cards[1].done, false)
    }
  })

  it("no avanza con productos incompletos ni vínculos ambiguos", () => {
    for (const rows of [[], [results[0], results[0]], [{ ...results[0], result_status: "pending" }]]) {
      const [, second] = paymentCards(docs, rows, [], new Map())
      assert.equal(second.resultId, null)
      assert.equal(second.done, false)
    }
  })

  it("valida la respuesta contra la visita, el documento y el método elegidos", () => {
    const collection = { visit_id: 4, document_result_id: 15, method: "check_declared" }
    const ok = { persisted: true, collection }
    assert.equal(confirmedPayment(ok, 4, 15, "check_declared"), true)
    assert.equal(confirmedPayment(ok, 4, 16, "check_declared"), false)
    assert.equal(confirmedPayment(ok, 4, 15, "cash"), false)
    assert.equal(confirmedPayment(ok, 5, 15, "check_declared"), false)
    assert.equal(confirmedPayment({ collection }, 4, 15, "check_declared"), false)
  })
})
