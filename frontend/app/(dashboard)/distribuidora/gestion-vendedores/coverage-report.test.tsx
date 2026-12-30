import { renderToStaticMarkup } from "react-dom/server"
import { describe, expect, it } from "vitest"
import { direct, rowsFor, type Customer, type Report, type Plan } from "./coverage-model"
import { CoverageSummary, summarizeCoverage } from "./coverage-report"

const example: Customer = {
  id: 1, name: "Tienda ficticia", city: "Villa", address: "Dirección confidencial",
  day: "Lunes", phone_only: false, has_phone: false,
  days: 6, months: 3, days30: 2, last: "2026-02-23", previous: null, net: 300_000,
}
const report: Report = {
  start: "2025-11-01", cutoff: "2026-02-28", seller: "titular", in_progress: false,
  closed: 120, expected: 120, supplementary_complete: true,
  items: [
    example,
    { ...example, id: 2, name: "Ejemplo Dos", days: 1, months: 1, days30: 1, net: 1_200_000 },
    { ...example, id: 3, name: "Ejemplo Tres", days: 1, months: 1, days30: 1, net: 500_000 },
    { ...example, id: 4, name: "Ejemplo Cuatro", days: 0, months: 0, days30: 0, last: null, net: 0 },
  ],
}
const plan: Plan = {
  version: 1, start: "2026-03-01", returnDate: "", seller: "titular", cutoff: report.cutoff,
  clients: [
    { id: 1, sector: "Sector A", assignee: "r" },
    { id: 2, sector: "Sector A", assignee: "r" },
    { id: 3, sector: "Sector B", assignee: direct },
    { id: 4, sector: "Sector C", assignee: "" },
  ],
}
const team = [
  { code: "r", name: "Reemplazo" },
  { code: direct, name: "Atención directa" },
  { code: "", name: "Por definir" },
]
const rows = rowsFor(report, plan)
const props = { report, plan, team, rows, selection: null, owner: "Titular" }

describe("Resumen impreso de cobertura", () => {
  it("reconcilia sectores, grupos y montos sin sumar dos veces al mismo comprador", () => {
    const stats = summarizeCoverage(team,rows)
    expect(stats.totals).toEqual({
      size: 4, frequent: 1, priority: 2, contact: 1, reserve: 1, net: 2_000_000, priorityNet: 1_500_000,
    })
    expect(stats.unassigned).toBe(1)
    expect(stats.distribution.map(d=>d.size)).toEqual([2,1,1])
    expect(stats.distribution[0].sectors).toEqual([["Sector A",2]])
  })
  it("imprime la comparación y oculta nombres de clientes y domicilios en el resumen", () => {
    const html = renderToStaticMarkup(<CoverageSummary {...props}/>)
    expect(html).toContain("75%")
    expect(html).toContain("50%")
    expect(html).toContain("1 por definir")
    expect(html).not.toContain('class="cr-appendix"')
    expect(html).not.toContain("Datos preliminares")
    expect(html).not.toContain(example.name)
    expect(html).not.toContain(example.address)
  })
  it("respeta el filtro en el anexo y mantiene los totales de toda la cartera", () => {
    const html = renderToStaticMarkup(<CoverageSummary {...props} selection={[rows[0]]} caption="Sector A"/>)
    const [summary, appendix] = html.split('class="cr-appendix"')
    expect(summary).toContain("2.000.000")
    expect(summary).not.toContain(example.name)
    expect(appendix).toContain(example.name)
    expect(appendix).toContain("300.000")
    expect(appendix).not.toContain("Ejemplo Dos")
    expect(appendix).not.toContain(example.address)
  })
  it("evita publicar porcentajes si el neto falta, es cero o hay devoluciones que exceden las otras ventas", () => {
    for (const nets of [[100, null, 0, 0], [0, 0, 0, 0], [100, 0, -5, 0]]) {
      const changed = rows.map((r,i) => ({...r, net: nets[i]}))
      const html = renderToStaticMarkup(<CoverageSummary {...props} rows={changed}/>)
      expect(html).not.toContain("concentran el")
      expect(html).not.toContain("NaN")
      expect(html).not.toContain("Infinity")
    }
  })
  it("se puede vaciar la fecha al editar y mantiene las advertencias si faltan cierres", () => {
    const html = renderToStaticMarkup(<CoverageSummary {...props} plan={{...plan,start:""}}
      report={{...report,closed:118,supplementary_complete:false}}/>)
    expect(html).toContain("Datos preliminares")
    expect(html).toContain("118 de 120")
    expect(html).toContain("Falta validar")
  })
  it("recalcula prioridad cuando se elige solo frecuencia y admite una cartera vacía", () => {
    const custom = {...plan, thresholds: {days: 4, months: 3, amount: 0 as const}}
    const html = renderToStaticMarkup(<CoverageSummary {...props} plan={custom} rows={rowsFor(report,custom)}/>)
    expect(html).toContain("1 cliente concentra")
    expect(html).not.toContain("por monto")
    expect(html).not.toContain("1.000.000")
    expect(renderToStaticMarkup(<CoverageSummary {...props} rows={[]}/>)).toContain("Sin clientes")
  })
})
