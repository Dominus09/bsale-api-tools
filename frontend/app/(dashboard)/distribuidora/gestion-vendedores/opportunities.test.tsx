import { renderToStaticMarkup } from "react-dom/server"
import { describe, expect, it } from "vitest"
import { OpportunityList } from "./opportunities"
import {
  filterOpportunities, initial, quantity,
  type Opportunity, type OpportunityReport, type ProductChange,
} from "./opportunity-model"

const lost: ProductChange = {
  variant_id: 1, name: "Té de prueba", description: "Lata 330 ml", category: "Bebidas",
  before_units: 48, recent_units: 0, units_per_box: 24, last_purchase: "2026-12-10", status: "lost",
}
const down: ProductChange = {
  ...lost, variant_id: 2, name: "Arroz de prueba", description: "Bolsa 1 kg", category: "Despensa",
  recent_units: 25, last_purchase: "2027-01-03", status: "down",
}
const customer: Opportunity = {
  id: 101, seller: "demo", name: "Local ficticio", city: "Puerto A", before_net: 30000,
  recent_net: 12000, before_days: 3, recent_days: 2, last_purchase: "2027-01-04",
  risk: true, sustained: false, ordered_today: false, products: [down,lost],
}
const report: OpportunityReport = {
  date: "2027-01-05", through: "2027-01-04", complete: true, baseline_complete: true,
  supplementary_complete: true, products_complete: true, orders_complete: true, omitted_products: 0,
  items: [
    customer,
    {...customer, id: 102, seller: "otro", name: "Pedido listo", ordered_today: true, sustained: true},
    {...customer, id: 103, name: "Nuevo surtido", recent_net: 35000, risk: false},
    {...customer, id: 104, name: "Atención prioritaria", city: "Puerto B", recent_net: 18000, sustained: true, products: []},
  ],
}

function render(changes: Partial<OpportunityReport> = {}) {
  return renderToStaticMarkup(<OpportunityList sellers={[{code:"demo",name:"Vendedor de prueba"}]}
    report={{...report,...changes}} filters={initial} onChange={()=>{}}/>)
}

describe("Oportunidades de Bodega Central", () => {
  it("prioriza la baja sostenida y suma el neto una vez por cliente en riesgo", () => {
    const {rows, risks, gap, counts} = filterOpportunities(report,initial)
    expect(rows.map(r => r.id)).toEqual([104,101,103])
    expect(risks).toBe(2)
    expect(gap).toBe(30000)
    expect(counts).toEqual({all:3,sustained:1,risk:2,lost:2,down:2,ordered:1})
    expect(filterOpportunities(report,{...initial,view:"ordered"}).rows.map(r=>r.id)).toEqual([102])
  })

  it("incluye productos sin recompra aunque el neto del cliente aumente", () => {
    const {rows,gap} = filterOpportunities(report,{...initial,seller:"demo",city:"Puerto A",view:"lost",query:"te de prueba lata 330ml"})
    expect(rows.map(r => [r.id,r.products])).toEqual([[101,[lost]],[103,[lost]]])
    expect(gap).toBe(18000)
    expect(filterOpportunities(report,{...initial,view:"sustained",query:"atencion"}).rows.map(r=>r.id)).toEqual([104])
  })

  it("exige que formato, categoría y motivo correspondan al mismo producto", () => {
    const filter = {...initial,category:"Despensa",query:"bolsa"}
    expect(filterOpportunities(report,{...filter,view:"lost"}).rows).toEqual([])
    expect(filterOpportunities(report,{...filter,query:"lata"}).rows).toEqual([])
    expect(filterOpportunities(report,{...filter,view:"down"}).rows[0].products).toEqual([down])
  })

  it("conserva sueltas y unidades fraccionarias sin inventar cajas", () => {
    expect(quantity(25,24)).toBe("1 caja + 1 un.")
    expect(quantity(48,24)).toBe("2 cajas")
    expect(quantity(2.5,null)).toBe("2,5 un.")
    expect(quantity(2,1)).toBe("2 un.")
  })

  it("muestra dos períodos de 28 días, tipo de presentación y accesos a la ficha", () => {
    const html = render()
    expect(html).toContain("Del 10/11/2026 al 07/12/2026 → Del 08/12/2026 al 04/01/2027")
    expect(html).toContain("Té de prueba · Lata 330 ml")
    expect(html).toContain("Ver ficha y gestiones")
    expect(html).not.toContain("Pedido listo")
    expect(html).not.toContain("Cifras preliminares")
  })

  it("oculta alertas con cierres incompletos y explica los datos parciales", () => {
    const empty = render({complete:false})
    expect(empty).toContain("Faltan datos de ventas")
    expect(empty).not.toContain("Local ficticio")
    const partial = render({products_complete:false,baseline_complete:false,orders_complete:false,supplementary_complete:false})
    expect(partial).toContain("Local ficticio")
    expect(partial).not.toContain("Té de prueba")
    expect(partial).not.toContain("Nuevo surtido")
    expect(partial).toContain("Cifras preliminares")
    expect(partial).toContain("Revisa las OC de hoy")
    expect(partial).toContain("Falta cerrar el período más antiguo")
    expect(render({omitted_products:2})).toContain("Clientes sin comparación")
  })
})
