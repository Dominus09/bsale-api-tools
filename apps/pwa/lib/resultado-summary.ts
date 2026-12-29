/** Resumen seguro para pantalla /entrega/resultado (sin PII extra). */

import { docStatusLabel, paymentMethodLabel } from "./delivery-labels.ts"
import { moneyCLP, salesDocumentLabel, salesDocumentTotal } from "./delivery-flow.ts"
import { stopNames } from "./driver-route.ts"

export function reportClientName(
  customerKey: string,
  client: { customer_key?: string; client_name?: string | null; fantasy_name?: string | null },
): string | null {
  if (!customerKey || client.customer_key !== customerKey) return null
  const { title, subtitle } = stopNames(client)
  return [title, subtitle].find(name => name && !/^(cliente|sin nombre|—)$/i.test(name)) ?? null
}


/** Evita compartir una copia anterior sin nombre o que corresponde a otra parada. */
export function reportMatchesClient(text: string | null | undefined, clientName: string | null) {
  if (!text || !clientName) return false
  const line = text.split("\n").find(row => row.startsWith("🏪 "))?.trim()
  const expected = "🏪 " + clientName
  return line === expected || Boolean(line?.startsWith(expected + " · "))
}

export type ResultadoDoc = {
  id?: number | null
  related_document_id?: number | null
  document_type?: string | null
  document_number?: number | string | null
  document_total?: number | null
  result_status?: string | null
}

export type ResultadoLine = {
  document_result_id?: number | null
  undelivered_note?: string | null
  product_name?: string | null
  planned_units?: number | null
  delivered_units?: number | null
  undelivered_reason?: string | null
}

export type ResultadoCollection = {
  method?: string | null
  declared_amount?: number | null
  document_result_id?: number | null
}

export type ResultadoConformity = {
  receptor_name?: string | null
  refused?: boolean | null
  invalidated_at?: string | null
  signed_at?: string | null
  signature_object_key?: string | null
  signature_url?: string | null
}

export function buildResultadoSummary(input: {
  docs?: ResultadoDoc[] | null
  lines?: ResultadoLine[] | null
  collections?: ResultadoCollection[] | null
  conformity?: ResultadoConformity | null
  deliveryObservations?: string | null
}): {
  docCount: number
  lineCount: number
  collectionCount: number
  hasConformity: boolean
  conformityLabel: string | null
  deliveryObservations: string | null
  compactLines: string[]
} {
  const docs = input.docs || []
  const lines = input.lines || []
  const cols = (input.collections || []).filter((c) => c.document_result_id != null)
  const conf = input.conformity
  const obs = (input.deliveryObservations || "").trim() || null
  const compact: string[] = []

  for (const d of docs) {
    const amount = salesDocumentTotal(d)
    const methods = cols.filter(c => c.document_result_id === d.id && c.method)
      .map(c => paymentMethodLabel(c.method))
    compact.push([
      salesDocumentLabel(d),
      amount == null ? null : (d.result_status === "partial" ? "Total del documento " : "") + moneyCLP(amount),
      docStatusLabel(d.result_status),
      ...new Set(methods),
    ].filter(Boolean).join(" · "))
  }
  if (obs) {
    compact.push(`Observaciones de entrega: ${obs}`)
  }

  // Solo mostrar firma si existe evidencia histórica real (no exigirla en V1).
  let conformityLabel: string | null = null
  let hasConformity = false
  if (conf && !conf.invalidated_at) {
    const hasSig =
      Boolean(conf.signature_object_key) ||
      Boolean(conf.signature_url) ||
      Boolean(conf.signed_at)
    if (conf.refused) {
      hasConformity = true
      conformityLabel = "Negativa de firma histórica"
      compact.push(`Firma histórica: ${conformityLabel}`)
    } else if (hasSig || conf.receptor_name) {
      hasConformity = true
      conformityLabel = conf.receptor_name
        ? `Firma histórica · ${String(conf.receptor_name)}`
        : "Firma histórica registrada"
      compact.push(conformityLabel)
    }
  }

  return {
    docCount: docs.length,
    lineCount: lines.length,
    collectionCount: cols.length,
    hasConformity,
    conformityLabel,
    deliveryObservations: obs,
    compactLines: compact,
  }
}

/** Mostrar diferencias persistidas por producto, sin inferir cero a partir de un dato ausente. */
export function deliveryShortages(docs: ResultadoDoc[], lines: ResultadoLine[]) {
  const folios = new Map(docs.filter(d => d.id != null).map(d => [String(d.id), d.document_number]))
  return lines.flatMap(line => {
    if (line.delivered_units == null || line.planned_units == null) return []
    const delivered = Number(line.delivered_units)
    const planned = Number(line.planned_units)
    if (!Number.isFinite(delivered) || !Number.isFinite(planned) || delivered < 0 || delivered >= planned) return []
    return [{
      product: line.product_name || "Producto",
      folio: folios.get(String(line.document_result_id)) ?? null,
      planned,
      delivered,
      missing: planned - delivered,
      reason: line.undelivered_reason || null,
      note: line.undelivered_note || null,
    }]
  })
}
