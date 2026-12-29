/** Helpers compartidos del circuito modular de entrega (P4.1). */

import type { DriverDocument } from "./api"

export type DeliveryStep = 1 | 2 | 3

export const STEP = {
  documentos: 1,
  cobranza: 2,
  cierre: 3,
  /** @deprecated alias Chofer V1: la ruta firma redirige a cierre */
  firma: 3,
} as const

export type StepKey = "documentos" | "cobranza" | "cierre" | "firma"

export const STEP_DEFS: ReadonlyArray<{
  step: DeliveryStep
  key: StepKey
  label: string
  path: string
}> = [
  { step: 1, key: "documentos", label: "Productos", path: "documentos" },
  { step: 2, key: "cobranza", label: "Pago", path: "cobranza" },
  { step: 3, key: "cierre", label: "Cierre", path: "cierre" },
]

export function stepPath(step: DeliveryStep): string {
  return STEP_DEFS.find((s) => s.step === step)?.path ?? "documentos"
}

export function moneyCLP(n: number | null | undefined): string {
  if (n == null || Number.isNaN(n)) return "—"
  return new Intl.NumberFormat("es-CL", {
    style: "currency",
    currency: "CLP",
    maximumFractionDigits: 0,
  }).format(n)
}

const VISIT_STATUS_LABELS: Record<string, string> = {
  in_progress: "En curso",
  completed: "Entregado",
  partial: "Entrega parcial",
  not_delivered: "No entregado",
  pending: "Pendiente",
  cancelled: "Cancelado",
}

export function visitStatusLabel(status: string | null | undefined): string {
  if (!status) return "Sin iniciar"
  return VISIT_STATUS_LABELS[status] || status
}

// Las visitas pueden conservar registros históricos sin datos fiscales.
// Nunca inferir tipo, folio o importe desde los campos de la orden original.
type SalesDocument = {
  related_document_id?: unknown
  oc_document_id?: unknown
  document_type?: unknown
  document_number?: unknown
  document_total?: unknown
  relation_source?: unknown
  is_probable_included?: unknown
}

function salesDocumentKind(doc: SalesDocument) {
  const type = String(doc.document_type ?? "").trim().toLowerCase()
  if (/^boleta(?:\s|$)/.test(type)) return "Boleta"
  if (/^factura(?:\s|$)/.test(type)) return "Factura"
  return null
}

export function isSalesDocument(doc: SalesDocument): boolean {
  return (
    Number.isSafeInteger(doc.related_document_id) && Number(doc.related_document_id) > 0 &&
    Number.isSafeInteger(doc.document_number) && Number(doc.document_number) > 0 &&
    Number(doc.oc_document_id) !== doc.related_document_id &&
    doc.relation_source !== "probable_match" && doc.is_probable_included !== true &&
    salesDocumentKind(doc) != null
  )
}

export function salesDocumentLabel(doc: SalesDocument): string {
  return isSalesDocument(doc)
    ? `${salesDocumentKind(doc)} ${doc.document_number}` : "Documento por verificar"
}

export function salesDocumentTotal(doc: SalesDocument): number | null {
  const n = doc.document_total
  return isSalesDocument(doc) && typeof n === "number" && Number.isFinite(n) && n >= 0
    ? n : null
}

/** Una venta sin líneas inequívocas no se puede confirmar. */
export function deliveryDocumentReady(doc: DriverDocument): boolean {
  const lines = doc.products ?? []
  return (
    salesDocumentTotal(doc) != null &&
    doc.quantities_registrable !== false &&
    doc.line_identity !== "ambiguous_display_only" && doc.line_identity !== "empty" &&
    lines.length > 0 &&
    (doc.product_count == null || doc.product_count === lines.length) &&
    lines.every((line) =>
      Number.isSafeInteger(line.source_detail_id) && Number(line.source_detail_id) > 0 &&
      Number.isFinite(line.unidades) && Number(line.unidades) > 0
    ) &&
    new Set(lines.map((line) => line.source_detail_id)).size === lines.length
  )
}

export function deliveryDocumentsReady(
  documents: readonly DriverDocument[],
  expectedCount: number,
): boolean {
  return (
    expectedCount > 0 && documents.length === expectedCount &&
    documents.every(deliveryDocumentReady) &&
    new Set(documents.map((doc) => doc.related_document_id)).size === documents.length
  )
}

/** Clave estable de documento para rutas: related_document_id || document_number. */
export function docKeyFromDocument(doc: {
  related_document_id?: number | string | null
  document_number?: number | string | null
}): string {
  const id = doc.related_document_id || doc.document_number
  return id == null || id === "" ? "" : String(id)
}

/** Contrastar las líneas guardadas con su propio documento, sin mezclar folios. */
export function docLineProgress(
  doc: DriverDocument,
  visitDocs: Array<Record<string, unknown>>,
  visitLines: Array<Record<string, unknown>>,
): {
  registrable: boolean
  expected: number
  registered: number
  pending: number
  complete: boolean
  quantityReviewPending: boolean
  label: string
  ok: boolean
  resultStatus: string
} {
  const key = docKeyFromDocument(doc)
  const expectedIds = (doc.products || [])
    .filter((p) => p.source_detail_id != null)
    .map((p) => Number(p.source_detail_id))
  const registrable = deliveryDocumentReady(doc)
  const matches = visitDocs.filter(
    (d) => String(d.related_document_id ?? "") === key,
  )
  const docMeta = matches[0]
  const resultStatus = String(docMeta?.result_status || "")
  const resultId = Number(docMeta?.id)
  const ambiguous = matches.length > 1 || (docMeta && (
    !Number.isSafeInteger(resultId) || resultId < 1 ||
    visitDocs.some((row) => row !== docMeta && Number(row.id) === resultId)
  ))
  if (!registrable || ambiguous) {
    return {
      registrable: false,
      expected: 0,
      registered: 0,
      pending: 0,
      complete: false,
      quantityReviewPending: false,
      label: "Solo lectura",
      ok: false,
      resultStatus,
    }
  }
  const lines = visitLines.filter((ln) => docMeta && Number(ln.document_result_id) === resultId)
  const registeredIds = new Set(lines.map((ln) => Number(ln.source_detail_id)))
  const registered = expectedIds.filter((id) => registeredIds.has(id)).length
  const pending = Math.max(0, expectedIds.length - registered)
  // Solo la API puede confirmar una parcial sin cantidades. Que falten líneas
  // por una carga incompleta no convierte un registro anterior en una parcial.
  const quantityReviewPending = resultStatus === "partial" &&
    docMeta?.quantity_review_pending === true && lines.length === 0
  const complete = docMeta?.quantity_review_pending === true
    ? quantityReviewPending
    : pending === 0 && registeredIds.size === expectedIds.length &&
      ["full", "partial", "none"].includes(resultStatus)
  let label = "Pendiente"
  if (complete) {
    if (resultStatus === "full") label = "Completo"
    else if (resultStatus === "partial") label = "Parcial"
    else if (resultStatus === "none") label = "Sin entrega"
  } else if (registered > 0) {
    label = "En registro"
  }
  return {
    registrable: true,
    expected: expectedIds.length,
    registered,
    pending,
    complete,
    quantityReviewPending,
    label,
    ok: complete,
    resultStatus,
  }
}

export function deliveryProgress(
  documents: DriverDocument[],
  expectedCount: number,
  visitDocs: Array<Record<string, unknown>>,
  visitLines: Array<Record<string, unknown>>,
) {
  const documentsReady = deliveryDocumentsReady(documents, expectedCount)
  const perDoc = documents.map((doc) => ({
    doc,
    prog: docLineProgress(doc, visitDocs, visitLines),
  }))
  const doneCount = perDoc.filter(({ prog }) => prog.complete).length
  const nextDoc = perDoc.find(({ prog }) => !prog.complete)?.doc
  const allSaved = documentsReady && doneCount === perDoc.length &&
    visitDocs.length === perDoc.length &&
    visitLines.every((line) => visitDocs.some((doc) => Number(doc.id) === Number(line.document_result_id)))
  const canPay = allSaved && perDoc.some(({ prog }) =>
    prog.resultStatus === "full" || prog.resultStatus === "partial"
  )
  const quantityReviewPending = perDoc.some(({ prog }) => prog.quantityReviewPending)
  // Las diferencias registradas con el flujo anterior conservan sus requisitos.
  const hasDetailedShortage = perDoc.some(({ prog }) =>
    !prog.quantityReviewPending && ["partial", "none"].includes(prog.resultStatus)
  ) || visitLines.some((ln) =>
    Number(ln.undelivered_units || 0) > 0 ||
    Number(ln.delivered_units || 0) < Number(ln.planned_units || 0)
  )
  const closureStatus = !canPay ? null : (quantityReviewPending || hasDetailedShortage) ? "partial" : "completed"
  return {
    documentsReady, perDoc, doneCount, nextDoc, allSaved, canPay, quantityReviewPending, closureStatus,
    observationsRequired: closureStatus === "partial" && hasDetailedShortage,
  }
}

/** customerKey se codifica con encodeURIComponent; la decodificación la hace cada página. */
export function encodeCustomerKey(customerKey: string): string {
  return encodeURIComponent(customerKey)
}

export function decodeCustomerKey(raw: string | string[] | undefined): string {
  const s = Array.isArray(raw) ? raw.join("/") : String(raw || "")
  try {
    return decodeURIComponent(s)
  } catch {
    return s
  }
}

type EntregaSubpath =
  | "documentos"
  | "cobranza"
  | "cierre"
  | "firma"
  | "incidencia"
  | "resultado"
  | "ficha"

/**
 * Construye el href de una pantalla del circuito de entrega.
 * `step` puede ser 1|2|3, un nombre de paso/subruta, o undefined (raíz /entrega).
 * `extra`: { docKey?, query? } — docKey agrega /documentos/[docKey].
 */
export function buildEntregaHref(
  planId: number | string,
  customerKey: string,
  step?: DeliveryStep | EntregaSubpath,
  extra?: { docKey?: string; query?: Record<string, string | number | null | undefined> },
): string {
  const base = `/despachos/${planId}/clientes/${encodeCustomerKey(customerKey)}/entrega`
  let path = base
  if (step === "ficha") {
    path = `/despachos/${planId}/clientes/${encodeCustomerKey(customerKey)}`
  } else if (step != null) {
    let sub = typeof step === "number" ? stepPath(step) : step
    if (sub === "firma") sub = "cierre"
    path = `${base}/${sub}`
    if (sub === "documentos" && extra?.docKey) {
      path += `/${encodeURIComponent(extra.docKey)}`
    }
  }
  const q = extra?.query
  if (q) {
    const sp = new URLSearchParams()
    for (const [k, v] of Object.entries(q)) {
      if (v != null && v !== "") sp.set(k, String(v))
    }
    const qs = sp.toString()
    if (qs) path += `?${qs}`
  }
  return path
}
