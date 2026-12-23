import type { DistribuidoraDispatchPrepPlanningRow as Order, DistribuidoraTruck } from "@/lib/api"
import { formatPreDespachoDeliveryDay } from "@/lib/delivery-day-detect"
import { normMunicipality } from "@/lib/distribuidora-logistics"
import { summarizeGroupWeights } from "@/lib/pre-despacho-weight"

export type TruckAssignments = Record<number, number | null>
export type LoadFilter = "all" | "unassigned" | "incomplete" | "no-gps" | number

export function rowHasGeo(row: Order) {
  return Boolean(row.has_georef && row.lat != null && row.lng != null)
}

export function summarizeLoad(rows: Order[], capacity?: number) {
  const weight = summarizeGroupWeights(rows)
  const known = rows.length > weight.unavailableCount
  const limit = capacity != null && Number.isFinite(capacity) && capacity > 0 ? capacity : null
  const utilization = known && limit != null ? weight.knownKg * 100 / limit : null
  const clients = new Set(rows.map(r => r.client_id).filter(id => id != null))
  return {
    weight, known, limit, utilization,
    over: limit != null && weight.knownKg > limit,
    count: rows.length,
    clients: clients.size,
    amount: rows.reduce((sum, row) => sum + (Number(row.total_amount) || 0), 0),
    cities: Array.from(new Set(rows.map(r => normMunicipality(r.municipality)))),
    days: Array.from(new Set(rows.map(formatPreDespachoDeliveryDay))),
  }
}

export function buildLoadBoard(rows: Order[], trucks: DistribuidoraTruck[], assignments: TruckAssignments) {
  const byTruck = new Map(trucks.map(t => [t.id, [] as Order[]]))
  const loaded = new Set<number>()
  const assigned: Order[] = []
  const unassigned = new Set<number>()
  const incomplete = new Set<number>()
  const noGps = new Set<number>()
  for (const row of rows) {
    const id = row.document_id
    loaded.add(id)
    if (!rowHasGeo(row)) noGps.add(id)
    if (summarizeGroupWeights([row]).incomplete) incomplete.add(id)
    const truck = assignments[id]
    const group = truck != null ? byTruck.get(truck) : undefined
    if (group) {
      group.push(row)
      assigned.push(row)
    } else unassigned.add(id)
  }
  const outside = Object.entries(assignments)
    .filter(([id, truck]) => truck != null && byTruck.has(truck) && !loaded.has(Number(id))).length
  return {
    assigned: summarizeLoad(assigned),
    unassigned, incomplete, noGps, outside,
    trucks: trucks.filter(t => byTruck.get(t.id)?.length).map(truck => ({
      truck, ...summarizeLoad(byTruck.get(truck.id) ?? [], truck.max_weight_kg),
    })),
  }
}

export function matchesLoad(row: Order, filter: LoadFilter, board: ReturnType<typeof buildLoadBoard>, assignments: TruckAssignments) {
  const id = row.document_id
  if (filter === "all") return true
  if (filter === "unassigned") return board.unassigned.has(id)
  if (filter === "incomplete") return board.incomplete.has(id)
  if (filter === "no-gps") return board.noGps.has(id)
  return assignments[id] === filter
}

/** Simular la carga final sobre todas las OC consultadas, incluso las ocultas por filtros locales. */
export function projectLoad(rows: Order[], assignments: TruckAssignments, selected: ReadonlySet<number>, truck: DistribuidoraTruck) {
  const next = rows.filter(row => assignments[row.document_id] === truck.id || selected.has(row.document_id))
  return summarizeLoad(next, truck.max_weight_kg)
}
