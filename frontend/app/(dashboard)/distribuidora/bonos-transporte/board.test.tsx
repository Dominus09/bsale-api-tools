import { renderToStaticMarkup } from "react-dom/server"
import { afterEach, describe, expect, it, vi } from "vitest"
import * as XLSX from "xlsx"

import { Overview } from "./overview"
import { RouteDetail } from "./route-detail"
import { boxInput, crewGaps, needsReview, requestReport, validSelection, type Member, type Report, type Route } from "./report"
import { makeWorkbook } from "./workbook"
import { santiagoMonth } from "./display"

const driver: Member = { key: "u:1", name: "Chofer de prueba", status: "met", role: "chofer", reason: null }
const helper: Member = { key: "p:2", name: "=1+1", status: "met", role: "peoneta", reason: "@SUM(A1)" }
const route: Route = {
  plan_id: 101, code: "PRUEBA-101", date: "2027-03-05", truck: "Ejemplo", driver_user_id: 1,
  driver_name: driver.name, assistant_count: 1, clients: 4, delivered: 4, partial: 0, failed: 0, missing: 0,
  boxes: 125.5, boxes_pending: false, boxes_override: null, box_reason: null,
  status: "met", flags: [], crew: [driver, helper], stops: [],
}
const report: Report = {
  month: "2027-03", revision: "a".repeat(64), closed: false, closed_at: null, problems: [],
  policy: { version: "demo", routes: [], boxes: [] }, workers: [helper], people: [], routes: [route], history: [],
}

afterEach(() => vi.unstubAllGlobals())

describe("Control mensual del transporte", () => {
  it("elige el mes operativo de Chile incluso al cambiar de mes en UTC", () => {
    expect(santiagoMonth(new Date("2027-03-01T01:00:00Z"))).toBe("2027-02")
  })

  it("exige personas distintas, sin chofer repetido y respetando la cantidad acordada", () => {
    const two = { ...route, assistant_count: 2 }
    expect(validSelection(two, ["p:2", "p:2"])).toBe(false)
    expect(validSelection(two, ["u:1", "p:2"])).toBe(false)
    expect(validSelection(two, ["p:2"])).toBe(false)
    expect(validSelection(two, ["p:2", ""])).toBe(false)
    expect(validSelection(two, ["p:2", "u:3"])).toBe(true)
    expect(validSelection({ ...route, assistant_count: 0 }, [])).toBe(true)
    expect(validSelection({ ...route, assistant_count: null }, [])).toBe(false)
  })

  it("marca los planes sin equipo antes de salir y los ajustes de volumen pendientes", () => {
    expect(crewGaps({ ...route, crew: [], driver_user_id: null, assistant_count: null })).toHaveLength(2)
    expect(needsReview({ ...route, crew: [{ ...driver, status: "excluded" }] })).toBe(true)
    expect(needsReview({ ...route, boxes_pending: true })).toBe(true)
    expect(needsReview({ ...route, crew: [driver, { ...helper, status: "pending" }] })).toBe(true)
    expect(needsReview(route)).toBe(false)
  })

  it("acepta la coma decimal y limita magnitud y precisión", () => {
    expect(boxInput("0")).toBe(0)
    expect(boxInput("100000")).toBe(100000)
    expect(boxInput("7,3214")).toBe(7.3214)
    for (const value of ["100001", "1.00123", "1e2", "-1", "", "1.500,3"]) expect(boxInput(value)).toBeNull()
  })

  it("suma las cajas físicas una vez y excluye rutas totalmente no evaluables", () => {
    const voided = { ...route, plan_id: 102, crew: route.crew.map(p => ({ ...p, status: "excluded" as const })) }
    const html = renderToStaticMarkup(<Overview data={{ ...report, routes: [route, voided] }} openPlan={() => {}} />)
    expect(html).toContain("125,5")
    expect(html).not.toContain(">251<")
    expect(html).toContain("No evaluable")
  })

  it("permite asignar por nombre desde el detalle únicamente mientras el mes está abierto", () => {
    const missing = { ...route, crew: [driver] }
    const render = (closed: boolean) => renderToStaticMarkup(<RouteDetail route={missing} report={{ ...report, closed }}
      busy={false} save={async () => true} />)
    expect(render(false)).toContain("Guardar tripulación")
    expect(render(false)).toContain("/planificaciones/101?tab=picking")
    expect(render(true)).not.toContain("Guardar tripulación")
    expect(render(true)).not.toContain("Agregar peoneta sin cuenta")
  })

  it("envía la revisión de origen una vez y detiene la escritura ante un conflicto", async () => {
    const send = vi.fn().mockResolvedValue(Response.json({ detail: "Datos cambiados" }, { status: 409 }))
    vi.stubGlobal("fetch", send)
    await expect(requestReport(report.month, new AbortController().signal, {
      revision: report.revision,
      update: { action: "crew", plan_id: 101, keys: ["p:2"], reason: "Salida de prueba" },
    })).rejects.toMatchObject({ status: 409 })
    expect(send).toHaveBeenCalledTimes(1)
    expect(send.mock.calls[0][0]).toMatch(/bonos-transporte\/crew$/)
    expect(JSON.parse(send.mock.calls[0][1].body)).toEqual({
      month: report.month, revision: report.revision, reason: "Salida de prueba", plan_id: 101, keys: ["p:2"],
    })
  })

  it("no acepta el informe de otro período", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json(report)))
    await expect(requestReport("2027-04", new AbortController().signal)).rejects.toThrow(/incompleta/)
  })

  it("exporta nombres y motivos como texto literal en Excel, con volumen físico separado", async () => {
    const book = await makeWorkbook(report)
    const actual = XLSX.read(XLSX.write(book, { type: "array", bookType: "xlsx" }), { type: "array" })
    expect(actual.Sheets["Evaluaciones"].D4).toMatchObject({ t: "s", v: "=1+1" })
    expect(actual.Sheets["Evaluaciones"].G4).toMatchObject({ t: "s", v: "@SUM(A1)" })
    expect(actual.Sheets["Evaluaciones"].D4.f).toBeUndefined()
    expect(actual.Sheets["Volumen por ruta"].I3.v).toBe(125.5)
    expect(actual.Sheets["Volumen por ruta"].I4).toBeUndefined()
  })
})
