import assert from "node:assert/strict"
import { test } from "node:test"
import { labelPrintItem, revalidateLabels, statusTimestamp } from "./etiquetas-revalidate.ts"
import { resolveEtiquetasPriceList } from "./etiquetas-price-list-map.ts"

const row = {
  id: "a", variantId: 17, companyId: 3, priceListId: 12, barcode: "00123",
  productName: "Producto", productType: "Tipo", variantName: "500 ml", displayName: "Producto 500 ml",
  price: 1000, salePrice: null, regularPrice: null, quantity: 4, isOffer: false,
}
const product = {
  barcode: row.barcode, variant_id: row.variantId, price_list_id: row.priceListId, price: 1100,
  product_name: "Producto", product_type: "Tipo", variant_name: "500 ml", display_name: row.displayName,
}

test("las tres razones sociales eligen su lista de sucursal aunque Ruta aparezca primero", () => {
  for (const [company, id, name] of [
    [" Minimarkets La Quillotana ", 2, "Minimarket"],
    ["CARLOS ROMERO", 3, "QUILLOTANA V"],
    ["La Quillotana SPA", 12, "SUPERMERCADO LA QUILLOTANA"],
  ]) {
    const resolved = resolveEtiquetasPriceList(company, [{ id: 13, name: "Ruta" }, { id, name }])
    assert.equal(resolved.auto, true)
    assert.equal(resolved.priceListId, String(id))
  }
})

test("los formatos A, B y C siguen el precio vigente y mantienen la cantidad", () => {
  for (const format of ["A", "B", "C"]) {
    const { refreshed, changed } = revalidateLabels([row], [product], 3, 12, format)
    assert.deepEqual(changed, [row.displayName])
    assert.equal(row.price, 1000)
    assert.equal(refreshed[0].quantity, 4)
    assert.equal(labelPrintItem(refreshed[0], format).price, 1100)
    assert.equal(labelPrintItem(refreshed[0], format).sale_price, 1100)
    assert.deepEqual(revalidateLabels(refreshed, [product], 3, 12, format).changed, [])
  }
})

test("una promoción explícita conserva sus valores solo en C, incluso si igualaba la lista anterior", () => {
  const promo = { ...row, salePrice: 1000, regularPrice: 1400, isOffer: true }
  const { refreshed, changed } = revalidateLabels([promo], [product], 3, 12, "C")
  assert.equal(changed.length, 1)
  const [next] = refreshed
  const offer = labelPrintItem(next, "C")
  assert.equal(offer.sale_price, 1000)
  assert.equal(offer.regular_price, 1400)
  assert.equal(labelPrintItem(next, "B").price, 1100)
  assert.equal(labelPrintItem(next, "A").sale_price, 1100)
  assert.equal(labelPrintItem({ ...next, isOffer: false }, "C").sale_price, 1100)
  assert.equal(labelPrintItem({ ...next, salePrice: null }, "C").sale_price, 1100)
})

test("bloquea datos ausentes, duplicados, inválidos o de otro contexto", () => {
  for (const price of [null, 0, -1, undefined, NaN, Infinity]) {
    assert.throws(() => revalidateLabels([row], [{ ...product, price }], 3, 12, "B"))
  }
  for (const products of [[], [product, product], [{ ...product, variant_id: 42 }],
    [{ ...product, price_list_id: 13 }], [{ ...product, barcode: "123" }]]) {
    assert.throws(() => revalidateLabels([row], products, 3, 12, "A"))
  }
  assert.throws(() => revalidateLabels([row], [product], 1, 12, "B"))
  assert.throws(() => revalidateLabels([row], [product], 3, 13, "B"))
  assert.throws(() => revalidateLabels([{ ...row, isOffer: true, salePrice: 0 }], [product], 3, 12, "C"))
})

test("la fecha se muestra en Santiago respetando el horario de verano e invierno", () => {
  assert.equal(statusTimestamp(null), null)
  assert.equal(statusTimestamp({ updated_at: "invalid" }), null)
  assert.match(statusTimestamp({ updated_at: "2026-12-23T16:01:36Z" }), /13:01/)
  assert.match(statusTimestamp({ updated_at: "2026-06-23T16:01:36Z" }), /12:01/)
})
