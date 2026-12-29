import { renderToStaticMarkup } from "react-dom/server"
import { describe, expect, it } from "vitest"
import { ContactPanel, type Inbox } from "./contact-inbox"

const base = {
  phone: "900000001", alternate: "", person: "", schedule: "", note: "", whatsapp: "none",
  verified: true, geo_verified: false, lat: null, lon: null,
}
const geo = { ...base, verified: false, lat: -41.5, lon: -72.8, geo_verified: true }
const seller = { codigo: "demo", nombre: "Vendedor de prueba", total: 3, verified: 1, missing: 1, complete: 0 }
const common = { city: "Comuna", rut: null, seller: "demo", updated: null }
const edit = {
  client_id: 1, seller_code: "demo", seller: seller.nombre, rut: null,
  latest: true, pending: true, created_at: "2027-02-01T14:00:00Z", processed_at: null,
  before_data: { ...base, phone: "", verified: false }, after_data: base,
}
const inbox: Inbox = {
  sellers: [seller],
  items: [
    { ...common, id: 1, name: "Local A", data: base, pending: true, phone_pending: true },
    { ...common, id: 2, name: "Local B", data: geo, pending: true, phone_pending: false },
    { ...common, id: 3, name: "Local C", data: { ...geo, phone: "" }, pending: false },
  ],
  edits: [
    { ...edit, ticket: "A", name: "Edición telefónica", phone_pending: true, geo_pending: false },
    { ...edit, ticket: "B", name: "Edición de mapa", client_id: 2, before_data: { ...base, verified: false },
      after_data: geo, phone_pending: false, geo_pending: true },
  ],
}

function render(data = inbox, changes = false) {
  const props = { data, message: "", busy: false, load: async () => {}, notify: () => {} }
  return renderToStaticMarkup(changes
    ? <ContactPanel {...props} view="changes"/>
    : <ContactPanel {...props} view="phones" openChanges={() => {}}/>)
}

describe("Verificación telefónica del ERP", () => {
  it("cuenta el número verificado sin GPS y deja pendiente un teléfono aunque el local tenga GPS", () => {
    const html = render()
    expect(html).toContain("1 de 3 teléfonos verificados")
    expect(html).toContain("1 sin número · 1 por verificar")
    expect(html).toContain("Pendientes (2)")
    expect(html).toContain("Sin número (1)")
    expect(html).toContain("Por verificar (1)")
    expect(html).toContain("Verificados (1)")
    expect(html).toContain("+56900000001 ✓ Verificado")
    expect(html).not.toMatch(/ubicación|google\.com\/maps|clientes completos|-41\.5/i)
  })

  it("separa la verificación de la copia en Bsale y deja intactos los pendientes solo de mapa", () => {
    const html = render()
    expect(html).toContain("Por actualizar en Bsale (1)")
    expect(html).toContain("Edición telefónica")
    expect(html).not.toContain("Edición de mapa")
    expect(html.match(/Ya actualicé Bsale/g)).toHaveLength(1)
    const all = render(inbox, true)
    expect(all).toContain("Edición de mapa")
    expect(all).toContain("-41.5, -72.8")
    expect(all.match(/Ya actualicé Bsale/g)).toHaveLength(2)
  })

  it("deriva ediciones mixtas a Cartera y evita marcar por accidente todo el cambio", () => {
    const mixed = { ...inbox.edits[0], geo_pending: true, after_data: { ...geo, verified: true } }
    const html = render({ ...inbox, edits: [mixed] })
    expect(html).toContain("Revisar cambios en Cartera")
    expect(html).not.toContain("Ya actualicé Bsale")
    expect(html).not.toContain("-41.5")
  })

  it("ante una API anterior evita cerrar cambios sin conocer el tipo de pendiente", () => {
    const legacy = { ...inbox.edits[0], phone_pending: undefined, geo_pending: undefined }
    const html = render({ ...inbox, edits: [legacy] })
    expect(html).toContain("Revisar pendientes anteriores en Cartera")
    expect(html).not.toContain("Ya actualicé Bsale")
    expect(html).toContain("1 de 3 teléfonos verificados")
  })
})
