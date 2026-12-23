import assert from "node:assert/strict"
import { test } from "node:test"
import {
  confirmedDriverId, dispatchForOrders, groupDispatchOrders, hasSameDayTrip, validDispatchDate,
} from "./dispatch-truck-draft.ts"
import { readPlanificacionPayload, writePlanificacionPayload } from "./planificacion-despacho-storage.ts"

const orders = [
  { truck_id: 2, document_id: 1001, camion: "Hino", stop_index: 1 },
  { truck_id: 8, document_id: 1002, camion: "Hino", stop_index: 1 },
  { truck_id: 2, document_id: 1003, camion: "Hino", stop_index: 2, has_georef: false },
]
const north = { driverUserId: 51, planningDate: "2026-12-23" }
const south = { driverUserId: 52, planningDate: "2026-12-24" }

test("Agrupa por camión sin confundir modelos idénticos ni perder OC sin ubicación", () => {
  const groups = groupDispatchOrders(orders)
  assert.deepEqual(groups.map(g => g.rows.map(r => r.document_id)), [[1001, 1003], [1002]])
  const drafts = dispatchForOrders(orders, { 2: north, 8: south, 9: north })
  assert.deepEqual(drafts, { 2: north, 8: south })
})

test("La sesión antigua no asigna una cuenta ni interpreta el día de entrega como fecha de salida", () => {
  const drafts = dispatchForOrders([{ ...orders[1], dia_entrega_label: "Jueves" }])
  assert.deepEqual(drafts[8], { driverUserId: null, planningDate: "" })
  assert.equal(confirmedDriverId(drafts[8], [{ user_id: 51 }]), null)
})

test("No se acepta un usuario que dejó de aparecer como chofer habilitado", () => {
  assert.equal(confirmedDriverId(north, [{ user_id: 51 }]), 51)
  assert.equal(confirmedDriverId(north, [{ user_id: 52 }]), null)
  assert.equal(confirmedDriverId(north, []), null)
  assert.equal(confirmedDriverId({ ...north, driverUserId: "51" }, [{ user_id: 51 }]), null)
})

test("La fecha civil es válida y no cambia de día por la zona horaria", () => {
  assert.equal(validDispatchDate("2028-02-29"), true)
  for (const raw of ["2026-02-29", "2026-12-32", "", "2026-01-01T00:00:00Z"]) {
    assert.equal(validDispatchDate(raw), false)
  }
})

test("Aviso de segundo viaje solo si coinciden cuenta y fecha", () => {
  assert.equal(hasSameDayTrip({ 2: north, 8: north }, 2), true)
  assert.equal(hasSameDayTrip({ 2: north, 8: { ...north, planningDate: south.planningDate } }, 2), false)
  assert.equal(hasSameDayTrip({ 2: north, 8: { ...south, planningDate: north.planningDate } }, 2), false)
  assert.equal(hasSameDayTrip(dispatchForOrders(orders), 2), false)
})

test("Recargar datos de las OC conserva las dos asignaciones de la sesión", () => {
  const cache = new Map()
  globalThis.window = {}
  globalThis.sessionStorage = { getItem: k => cache.get(k), setItem: (k, v) => cache.set(k, v) }
  try {
    const dispatchByTruck = { 2: north, 8: south }
    writePlanificacionPayload({ submittedAt: "2026-12-22", planSessionId: "qa-map-1234", orders, dispatchByTruck })
    writePlanificacionPayload({ ...readPlanificacionPayload(), orders: orders.map(o => ({ ...o, weight_kg: 10 })) })
    const restored = readPlanificacionPayload()
    assert.deepEqual(dispatchForOrders(restored.orders, restored.dispatchByTruck), dispatchByTruck)
  } finally {
    delete globalThis.window
    delete globalThis.sessionStorage
  }
})
