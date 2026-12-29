/**
 * Helpers seguros para listado de clientes (online/offline).
 * Evita excepciones de render por snapshots parciales o mal formados.
 */

import type { DriverDocument } from "./api"
import { isSalesDocument, salesDocumentTotal } from "./delivery-flow.ts"
import { asAmount } from "./money-display.ts"

export type SafeClientCard = {
  customer_key: string
  client_name?: string | null
  fantasy_name?: string | null
  city?: string | null
  address?: string | null
  observations?: string | null
  document_count: number
  document_numbers: string[]
  latitude: number | null
  longitude: number | null
  amount_total?: number | null
  has_coordinates: boolean
  route_order?: number | null
  visit_status?: string | null
  attention_status?: string | null
  attention_label_es?: string | null
  result_reason?: string | null
  semaphore_color?: string | null
  closure_review_status?: string | null
  admin_review_pending?: boolean
}

function folios(raw: unknown): string[] {
  return Array.isArray(raw)
    ? [...new Set(raw.filter((v) => typeof v === "string" || typeof v === "number")
        .map((v) => String(v).trim()).filter(v => /^\d+$/.test(v) && Number.isSafeInteger(Number(v)) && Number(v) > 0))]
    : []
}

/** Filtra entradas inválidas del snapshot/API sin inventar clientes. */
export function normalizeClientCards(raw: unknown, pickingReady?: boolean): {
  items: SafeClientCard[]
  skipped: number
} {
  if (!Array.isArray(raw)) return { items: [], skipped: 0 }
  const items: SafeClientCard[] = []
  let skipped = 0
  for (const row of raw) {
    if (!row || typeof row !== "object") {
      skipped += 1
      continue
    }
    const r = row as Record<string, unknown>
    const key = r.customer_key
    if (typeof key !== "string" || !key.trim()) {
      skipped += 1
      continue
    }
    // El listado devuelve folios del picking y, por separado, referencias internas.
    // Una copia antigua o incompleta nunca debe convertir esas referencias en una venta.
    const rawCount = Number(r.document_count)
    const docCount = pickingReady !== false && Number.isSafeInteger(rawCount) && rawCount > 0 ? rawCount : 0
    const numbers = docCount > 0 ? folios(r.document_numbers) : []
    const amount = numbers.length === docCount && docCount > 0 ? asAmount(r.amount_total) : null
    items.push({
      customer_key: key,
      client_name: (r.client_name as string | null | undefined) ?? null,
      fantasy_name: (r.fantasy_name as string | null | undefined) ?? null,
      city: (r.city as string | null | undefined) ?? null,
      address: (r.address as string | null | undefined) ?? null,
      observations: driverObservations(r.observations),
      document_numbers: numbers,
      latitude: r.has_coordinates && typeof r.latitude === "number" && Math.abs(r.latitude) <= 90 ? r.latitude : null,
      longitude: r.has_coordinates && typeof r.longitude === "number" && Math.abs(r.longitude) <= 180 ? r.longitude : null,
      document_count: docCount,
      amount_total: amount != null && amount >= 0 ? amount : null,
      has_coordinates: Boolean(r.has_coordinates),
      route_order:
        typeof r.route_order === "number" && Number.isFinite(r.route_order)
          ? r.route_order
          : null,
      visit_status: (r.visit_status as string | null | undefined) ?? null,
      attention_status: (r.attention_status as string | null | undefined) ?? null,
      attention_label_es:
        (r.attention_label_es as string | null | undefined) ?? null,
      result_reason: (r.result_reason as string | null | undefined) ?? null,
      semaphore_color: (r.semaphore_color as string | null | undefined) ?? null,
      closure_review_status:
        (r.closure_review_status as string | null | undefined) ?? null,
      admin_review_pending: Boolean(r.admin_review_pending),
    })
  }
  return { items, skipped }
}

/** Conserva notas libres y traduce los dos avisos de despacho al lenguaje del chofer. */
export function driverObservations(raw: unknown) {
  if (typeof raw !== "string") return null
  return raw.trim()
    .replace("Hay varias direcciones en las OC.", "Hay varias direcciones.")
    .replace("El cliente del documento no coincide con la OC.", "El documento corresponde a otro cliente.")
}

/** La ficha usa el total final de cada documento vinculado, nunca el monto de la ruta ni un saldo. */
export function clientSalesSummary(documents: DriverDocument[], expected: number) {
  const seen = new Set<number>()
  const sales: { doc: DriverDocument; amount: number | null }[] = []
  let total = 0
  let complete = expected > 0 && documents.length === expected
  for (const doc of documents) {
    if (!isSalesDocument(doc) || seen.has(Number(doc.related_document_id))) {
      complete = false
      continue
    }
    seen.add(Number(doc.related_document_id))
    const value = salesDocumentTotal(doc)
    if (value == null) complete = false
    else total += value
    sales.push({ doc, amount: value })
  }
  return { sales, amount: complete ? total : null }
}

/** Extrae URLs /_next/static referenciadas en un documento HTML. */
export function extractNextStaticAssets(html: string): string[] {
  if (!html) return []
  const found = new Set<string>()
  const re = /(?:src|href)=["'](\/_next\/static\/[^"'\s>#]+)/g
  let m: RegExpExecArray | null
  while ((m = re.exec(html))) {
    found.add(m[1])
  }
  return [...found]
}
