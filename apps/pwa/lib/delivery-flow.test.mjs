import assert from "node:assert/strict"
import { describe, it } from "node:test"

import {
  buildEntregaHref,
  deliveryDocumentsReady,
  deliveryProgress,
  docKeyFromDocument,
  moneyCLP,
  isSalesDocument,
  salesDocumentLabel,
  salesDocumentTotal,
} from "./delivery-flow.ts"

describe("delivery-flow helpers", () => {
  it("moneyCLP formatea CLP", () => {
    assert.match(moneyCLP(155033), /155/)
  })

  it("docKey prioriza related_document_id", () => {
    assert.equal(docKeyFromDocument({ related_document_id: 9, document_number: 1 }), "9")
    assert.equal(docKeyFromDocument({ document_number: 51819 }), "51819")
  })

  it("buildEntregaHref rutas modulares", () => {
    assert.equal(
      buildEntregaHref(12, "C-1", "documentos"),
      "/despachos/12/clientes/C-1/entrega/documentos",
    )
    assert.equal(
      buildEntregaHref(12, "C-1", "documentos", { docKey: "99" }),
      "/despachos/12/clientes/C-1/entrega/documentos/99",
    )
    assert.equal(buildEntregaHref(12, "C-1", "ficha"), "/despachos/12/clientes/C-1")
  })
})

describe("confirmación por factura", () => {
  const product = { source_detail_id: 41, unidades: 4 }
  const doc = {
    related_document_id: 800,
    document_number: 123,
    document_type: "Factura",
    document_total: 4200,
    products: [product],
    product_count: 1,
    quantities_registrable: true,
    line_identity: "reliable",
  }
  const doc2 = { ...doc, related_document_id: 801, document_number: 124 }
  const saved = { id: 91, related_document_id: 800, result_status: "full" }
  const saved2 = { id: 92, related_document_id: 801, result_status: "partial" }
  const line = { document_result_id: 91, source_detail_id: 41 }
  const line2 = { document_result_id: 92, source_detail_id: 41 }

  it("identifica boletas y facturas asociadas sin usar el monto de la orden", () => {
    const boleta = { ...doc, document_type: "BOLETA ELECTRÓNICA", oc_number: 211, oc_total: 8000 }
    assert.equal(salesDocumentLabel(boleta), "Boleta 123")
    assert.equal(salesDocumentTotal(boleta), 4200)
    assert.equal(salesDocumentLabel({ ...doc, document_type: "factura exenta" }), "Factura 123")
    assert.equal(salesDocumentTotal({ ...boleta, document_total: 0 }), 0)
    for (const value of [null, undefined, -2, NaN, Infinity]) {
      const missing = { ...boleta, document_total: value }
      assert.equal(salesDocumentTotal(missing), null)
      assert.equal(deliveryDocumentsReady([missing], 1), false)
    }
    for (const change of [
      { document_type: "OC" }, { document_type: "Orden de compra" }, { document_type: null },
      { document_type: "Nota de crédito por factura" }, { related_document_id: null },
      { oc_document_id: doc.related_document_id }, { document_number: 0 },
      { relation_source: "probable_match" }, { is_probable_included: true },
    ]) {
      const row = { ...boleta, ...change }
      assert.equal(isSalesDocument(row), false)
      assert.equal(salesDocumentLabel(row), "Documento por verificar")
      assert.equal(salesDocumentTotal(row), null)
      assert.equal(deliveryDocumentsReady([row], 1), false)
    }
  })

  it("rechaza clientes sin documentos, con documentos faltantes o repetidos", () => {
    assert.equal(deliveryDocumentsReady([], 0), false)
    assert.equal(deliveryDocumentsReady([doc], 2), false)
    assert.equal(deliveryDocumentsReady([doc, doc], 2), false)
    assert.equal(deliveryDocumentsReady([doc, doc2], 2), true)
    assert.equal(deliveryProgress([], 0, [], []).canPay, false)
  })

  it("mantiene en consulta OC sin factura o detalle no verificable", () => {
    for (const change of [
      { related_document_id: null },
      { document_number: null },
      { quantities_registrable: false },
      { line_identity: "ambiguous_display_only" },
      { products: [], product_count: 0 },
      { product_count: 2 },
      { products: [product, product], product_count: 2 },
      { products: [{ ...product, source_detail_id: null }] },
      { products: [{ ...product, unidades: 0 }] },
      { products: [{ ...product, unidades: null }] },
    ]) {
      const docs = [doc, { ...doc2, ...change }]
      const progress = deliveryProgress(docs, 2, [saved, saved2], [line, line2])
      assert.equal(progress.documentsReady, false)
      assert.equal(progress.doneCount, 1)
      assert.equal(progress.canPay, false)
    }
  })

  it("no cruza líneas entre folios ni avanza con un documento pendiente", () => {
    const progress = deliveryProgress([doc, doc2], 2, [saved, saved2], [line, line])
    assert.equal(progress.doneCount, 1)
    assert.equal(progress.nextDoc.document_number, 124)
    assert.equal(progress.canPay, false)
    const pending = { ...saved2, result_status: "pending" }
    assert.equal(deliveryProgress([doc, doc2], 2, [saved, pending], [line, line2]).canPay, false)
    assert.equal(deliveryProgress([doc, doc2], 2, [saved, saved2], [line, line2]).canPay, true)
  })

  it("cierra una parcial sin inventar cantidades y solo si el servidor marcó el folio para revisión", () => {
    const review = { ...saved2, quantity_review_pending: true }
    const partial = deliveryProgress([doc2], 1, [review], [])
    assert.equal(partial.canPay, true)
    assert.equal(partial.closureStatus, "partial")
    assert.equal(partial.quantityReviewPending, true)
    assert.equal(partial.observationsRequired, false)
    assert.equal(partial.perDoc[0].prog.registered, 0)
    assert.equal(partial.perDoc[0].prog.label, "Parcial")
    for (const row of [
      saved2,
      { ...review, id: null },
      { ...review, result_status: "full" },
      { ...review, result_status: "pending" },
      { ...review, quantity_review_pending: "true" },
    ]) {
      const incomplete = deliveryProgress([doc2], 1, [row], [])
      assert.equal(incomplete.canPay, false)
      assert.equal(incomplete.closureStatus, null)
    }
    assert.equal(deliveryProgress([doc2], 1, [review], [line2]).canPay, false)
    assert.equal(deliveryProgress([doc2], 1, [review], [line]).canPay, false)
    assert.equal(deliveryProgress([doc2], 1, [review, review], []).canPay, false)
  })

  it("mantiene la parcial en una visita con otro folio completo y bloquea datos incompletos", () => {
    const review = { ...saved2, quantity_review_pending: true }
    const docs = [doc, doc2]
    const both = [saved, review]
    assert.equal(deliveryProgress(docs, 2, both, [line]).closureStatus, "partial")
    assert.equal(deliveryProgress(docs, 2, both, [line]).observationsRequired, false)
    const former = { ...saved, result_status: "partial" }
    assert.equal(deliveryProgress(docs, 2, [former, review], [{ ...line, undelivered_units: 3 }]).observationsRequired, true)
    assert.equal(deliveryProgress(docs, 2, [review], []).closureStatus, null)
    assert.equal(deliveryProgress(docs, 2, both, []).closureStatus, null)
    assert.equal(deliveryProgress(docs, 2, [saved, { ...review, id: saved.id }], [line]).canPay, false)
    assert.equal(deliveryProgress([doc], 1, [saved], [line]).closureStatus, "completed")
    assert.equal(deliveryProgress([doc2], 1, [saved2], [line2]).closureStatus, "partial")
  })

  it("permite seguir al pago con entrega parcial y deriva sin entrega a incidencia", () => {
    const rejected = { ...saved, result_status: "none" }
    const noDelivery = deliveryProgress([doc], 1, [rejected], [line])
    assert.equal(noDelivery.allSaved, true)
    assert.equal(noDelivery.canPay, false)
    assert.equal(deliveryProgress([doc, doc2], 2, [rejected, saved2], [line, line2]).canPay, true)
  })
})
