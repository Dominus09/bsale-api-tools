/**
 * Resolución dual Normal + Socio para Etiquetas V2.
 * Individual: 2× GET /labels/product
 * Masivo/Excel: 2× POST /labels/resolve (batch), merge por variant_id.
 */

import {
  lookupLabelProduct,
  resolveLabelProductsBatch,
  type LabelProductResolved,
} from "@/lib/api"
import {
  socioPriceStatus,
  statusLabel,
  type SocioPriceStatus,
} from "@/lib/etiquetas2-status"

export type { SocioPriceStatus }
export { socioPriceStatus, statusLabel }

export type Etiquetas2ProductRow = {
  id: string
  variantId: number
  barcode: string
  productType: string
  productName: string
  variantName: string
  displayName: string
  /** Precio lista normal */
  normalPrice: number | null
  /** Precio lista socio */
  socioPrice: number | null
  /** Reservado WOW — null en esta iteración */
  wowPrice: number | null
  quantity: number
  status: SocioPriceStatus
  normalListName?: string | null
  socioListName?: string | null
}

function newRowId(variantId: number): string {
  return `${variantId}-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`
}

function mergeDual(
  normal: LabelProductResolved | null,
  socio: LabelProductResolved | null,
  quantity: number,
  normalListId: number,
  socioListId: number,
): Etiquetas2ProductRow | null {
  const base = normal ?? socio
  if (!base) return null
  if (
    normal && socio &&
    (normal.variant_id !== socio.variant_id || normal.barcode !== socio.barcode)
  ) {
    throw new Error(`Las listas no coinciden para el código ${base.barcode}. Revise la variante en Bsale.`)
  }
  if (
    normalListId === socioListId ||
    (normal?.price != null && normal.price_list_id !== normalListId) ||
    (socio?.price != null && socio.price_list_id !== socioListId)
  ) {
    throw new Error(`Revise las listas de precios del código ${base.barcode}.`)
  }

  const normalPrice =
    normal?.price != null && Number.isFinite(normal.price) ? normal.price : null
  const socioPrice =
    socio?.price != null && Number.isFinite(socio.price) ? socio.price : null

  return {
    id: newRowId(base.variant_id),
    variantId: base.variant_id,
    barcode: base.barcode,
    productType: base.product_type || "",
    productName: base.product_name,
    variantName: base.variant_name || "",
    displayName: base.display_name,
    normalPrice,
    socioPrice,
    wowPrice: null,
    quantity: Math.max(1, quantity),
    status: socioPriceStatus(normalPrice, socioPrice),
    normalListName: normal?.price_list_name ?? null,
    socioListName: socio?.price_list_name ?? null,
  }
}

/** Escaneo / búsqueda individual: 2 requests paralelos. */
export async function lookupDualLabelProduct(
  companyId: number,
  normalListId: number,
  socioListId: number,
  barcode: string,
): Promise<Etiquetas2ProductRow | null> {
  const [normal, socio] = await Promise.all([
    lookupLabelProduct(companyId, normalListId, barcode),
    lookupLabelProduct(companyId, socioListId, barcode),
  ])
  return mergeDual(normal, socio, 1, normalListId, socioListId)
}

export function hasDualPrices(row: Etiquetas2ProductRow): boolean {
  return [row.normalPrice, row.socioPrice].every(
    (price) => price != null && Number.isFinite(price) && Math.round(price) > 0,
  )
}

/** Conservar el orden y las copias de la cola. Un código reasignado exige volver a escanear. */
export function revalidateDualLabelRows(
  rows: Etiquetas2ProductRow[],
  resolved: Etiquetas2ProductRow[],
) {
  const byBarcode = new Map(resolved.map((row) => [row.barcode, row]))
  const changed: string[] = []
  if (byBarcode.size !== resolved.length || resolved.length !== rows.length) {
    throw new Error("Hay productos sin confirmar o duplicados. Revise los códigos de la cola.")
  }
  const refreshed = rows.map((row) => {
    const fresh = byBarcode.get(row.barcode)
    if (!fresh || fresh.variantId !== row.variantId) {
      throw new Error(`Cambió la variante del código ${row.barcode}. Retírela y vuelva a escanearla.`)
    }
    if (!hasDualPrices(fresh)) {
      throw new Error(`Falta el precio normal o socio de ${row.displayName} (${row.barcode}). Revise Bsale.`)
    }
    if (fresh.normalPrice !== row.normalPrice || fresh.socioPrice !== row.socioPrice) {
      changed.push(fresh.displayName)
    }
    return { ...fresh, id: row.id, quantity: row.quantity }
  })
  return { refreshed, changed }
}

/**
 * Excel / cola masiva: exactamente 2 batches (Normal + Socio), merge por variant_id.
 */
export async function resolveDualLabelProductsBatch(
  companyId: number,
  normalListId: number,
  socioListId: number,
  items: { barcode: string; quantity?: number }[],
): Promise<{
  resolved: Etiquetas2ProductRow[]
  errors: {
    line: number
    barcode: string
    error: string
  }[]
}> {
  const [normalBatch, socioBatch] = await Promise.all([
    resolveLabelProductsBatch(companyId, normalListId, items),
    resolveLabelProductsBatch(companyId, socioListId, items),
  ])

  const socios = new Map(socioBatch.resolved.map((s) => [s.variant_id, s]))
  if (
    socios.size !== socioBatch.resolved.length ||
    new Set(normalBatch.resolved.map((r) => r.variant_id)).size !== normalBatch.resolved.length
  ) {
    throw new Error("Hay variantes duplicadas. Revise los códigos de ambas listas.")
  }
  const resolved: Etiquetas2ProductRow[] = []

  // El código de barras por sí solo no identifica una variante.
  for (const n of normalBatch.resolved) {
    const s = socios.get(n.variant_id) ?? null
    const row = mergeDual(n, s, n.quantity, normalListId, socioListId)
    if (row) resolved.push(row)
    socios.delete(n.variant_id)
  }

  // Productos solo en Socio (sin precio Normal) — aún se listan para revisión.
  for (const s of socios.values()) {
    const row = mergeDual(null, s, s.quantity, normalListId, socioListId)
    if (row) resolved.push(row)
  }
  if (new Set(resolved.map((r) => r.barcode)).size !== resolved.length) {
    throw new Error("El mismo código aparece en más de una variante. Revise las listas en Bsale.")
  }

  const errors = [
    ...normalBatch.errors.map((e) => ({
      line: e.line,
      barcode: e.barcode,
      error: `[Normal] ${e.error}`,
    })),
    ...socioBatch.errors.map((e) => ({
      line: e.line,
      barcode: e.barcode,
      error: `[Socio] ${e.error}`,
    })),
  ]

  return { resolved, errors }
}
