import { describe, expect, it } from "vitest"
import { buildLoadBoard, matchesLoad, projectLoad, summarizeLoad } from "@/lib/pre-despacho-carga"
import type { DistribuidoraDispatchPrepPlanningRow as Order } from "@/lib/api"

const truck = { id: 7, name: "Hino", plate: "AA-001", max_weight_kg: 1000 }
const fleet = [truck, { ...truck, id: 8, plate: "AA-002" }]
const rows: Order[] = [
  { document_id: 1, client_id: 10, total_amount: 2200, weight_kg: 700, has_georef: true, lat: -42, lng: -73,
    municipality: "Castro", dia_entrega_detectado: "jueves" },
  { document_id: 2, client_id: 10, total_amount: 1200, weight_kg: 300, productos_sin_peso: 1,
    municipality: "Castro", dia_entrega_detectado: "jueves" },
  { document_id: 3, client_id: 11, weight_kg: 200, porcentaje_cobertura_peso: 90 },
  { document_id: 4, weight_kg: 800, weight: { status: "unavailable" } },
]

describe("Pre-despacho OC · carga de camiones", () => {
  it("separa camiones del mismo modelo y cuenta una sola vez al cliente repetido", () => {
    const board = buildLoadBoard(rows, fleet, { 1: 7, 2: 7, 3: 8 })
    expect(board.trucks).toHaveLength(2)
    expect(board.trucks[0]).toMatchObject({
      clients: 1, count: 2, amount: 3400, cities: ["Castro"], days: ["Jueves"],
      utilization: 100, over: false, weight: { incomplete: true, knownKg: 1000 },
    })
    expect(board.assigned.count).toBe(3)
    expect(board.unassigned).toEqual(new Set([4]))
  })

  it("advierte un filtro de servidor sin incorporar carga fuera de la consulta", () => {
    const board = buildLoadBoard(rows.slice(0, 1), fleet, { 1: 7, 2: 7, 3: null, 4: 8 })
    expect(board.assigned.weight.knownKg).toBe(700)
    expect(board.outside).toBe(2)
  })

  it("incluye solo una vez las OC que ya estaban en el camión de destino", () => {
    const projected = projectLoad(rows, { 1: 7, 2: 7, 3: 8 }, new Set([1, 3]), truck)
    expect(projected).toMatchObject({ count: 3, utilization: 120, over: true, weight: { knownKg: 1200, partialCount: 2 } })
  })

  it("no usa la capacidad de un vehículo retirado ni pierde una OC sin GPS", () => {
    const assignments = { 1: 999, 2: 7, 3: 8 }
    const board = buildLoadBoard(rows, fleet, assignments)
    expect(board.assigned.count).toBe(2)
    expect(rows.filter(r => matchesLoad(r, "no-gps", board, assignments))).toEqual(rows.slice(1))
    expect(board.unassigned).toEqual(new Set([1, 4]))
    expect(board.incomplete).toEqual(new Set([2, 3, 4]))
    expect(rows.filter(r => matchesLoad(r, 7, board, assignments))).toEqual([rows[1]])
  })

  it("evita mostrar el peso desconocido o en cálculo como un camión vacío", () => {
    const load = summarizeLoad([rows[3], { document_id: 5, weight_kg: 875, weight: { status: "loading" } }], 1000)
    expect(load).toMatchObject({ known: false, utilization: null, weight: { unavailableCount: 2, incomplete: true } })
  })

  it("no calcula porcentaje para capacidad sin registrar", () => {
    expect(summarizeLoad(rows, 0)).toMatchObject({ limit: null, over: false, utilization: null })
  })
})
