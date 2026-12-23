import type { LabelPriceStatus, LabelProductResolved } from "@/lib/api"
import type { LabelFormat, LabelPrintItem } from "@/lib/sucursales-labels-pdf"

export type LabelRow = {
  id: string
  companyId: number
  priceListId: number | null
  variantId: number
  barcode: string
  productType: string
  productName: string
  variantName: string
  displayName: string
  price: number | null
  /** Solo una oferta explícita. null sigue el precio de la lista. */
  salePrice: number | null
  regularPrice: number | null
  promotionSnapshotId?: number
  quantity: number
  isOffer: boolean
}

export function statusTimestamp(status: LabelPriceStatus | null) {
  if (!status?.updated_at) return null
  const date = new Date(status.updated_at)
  return Number.isFinite(date.getTime())
    ? date.toLocaleString("es-CL", {
        timeZone: "America/Santiago",
        hour12: false,
        dateStyle: "short",
        timeStyle: "short",
      })
    : null
}

export function labelPrintItem(r: LabelRow, format: LabelFormat): LabelPrintItem {
  const offer = format === "C" && r.isOffer
  return {
    barcode: r.barcode,
    productType: r.productType,
    productName: r.productName,
    variantName: r.variantName,
    price: r.price,
    sale_price: offer ? r.salePrice ?? r.price : r.price,
    regular_price: offer ? r.regularPrice : null,
    isOffer: offer,
    quantity: r.quantity,
  }
}

function validPrice(price: number | null) {
  return price != null && Number.isFinite(price) && Math.round(price) > 0
}

/** La cola pertenece a una empresa y lista. Nunca sustituir una variante por otra. */
export function revalidateLabels(
  rows: LabelRow[],
  products: LabelProductResolved[],
  companyId: number,
  priceListId: number,
  format: LabelFormat,
) {
  const byBarcode = new Map(products.map((product) => [product.barcode, product]))
  const changed: string[] = []
  if (byBarcode.size !== products.length) {
    throw new Error("Hay códigos duplicados en la lista. Revise las variantes en Bsale.")
  }
  const refreshed = rows.map((row) => {
    const p = byBarcode.get(row.barcode)
    if (!p || p.variant_id !== row.variantId) {
      throw new Error(`El código ${row.barcode} cambió o ya no existe. Retírelo y vuelva a escanearlo.`)
    }
    if (row.companyId !== companyId || row.priceListId !== priceListId || p.price_list_id !== priceListId) {
      throw new Error(`Revise la empresa y la lista de precios. Vuelva a agregar el código ${row.barcode}.`)
    }
    if (!validPrice(p.price)) {
      throw new Error(`Falta un precio válido para ${p.display_name} (${row.barcode}). Revise Bsale.`)
    }
    if (format === "C" && row.isOffer && (
      (row.salePrice != null && !validPrice(row.salePrice)) ||
      (row.regularPrice != null && !validPrice(row.regularPrice))
    )) {
      throw new Error(`Revise los precios de oferta de ${p.display_name}. Deben ser mayores que cero.`)
    }
    if (row.price !== p.price) changed.push(p.display_name)
    return {
      ...row,
      price: p.price,
      productType: p.product_type || "",
      productName: p.product_name,
      variantName: p.variant_name || "",
      displayName: p.display_name,
    }
  })
  return { refreshed, changed }
}
