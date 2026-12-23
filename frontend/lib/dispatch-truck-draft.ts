import type { DispatchPlanDriverOption } from "./api"
import type { PlanificacionStoredOrder } from "./planificacion-despacho-storage"

export type DispatchDraft = { driverUserId: number | null; planningDate: string }
export type DispatchByTruck = Record<number, DispatchDraft>
export const blankDispatch: DispatchDraft = { driverUserId: null, planningDate: "" }

// El día indicado en una OC puede ser el de entrega, no el de salida del camión.
export function validDispatchDate(value: string): boolean {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value) || value.startsWith("0000")) return false
  const date = new Date(value + "T00:00:00Z")
  return Number.isFinite(date.getTime()) && date.toISOString().slice(0, 10) === value
}

export function confirmedDriverId(draft: DispatchDraft, drivers: DispatchPlanDriverOption[]) {
  const id = draft.driverUserId
  return id && Number.isSafeInteger(id) && id > 0 && drivers.some((d) => d.user_id === id)
    ? id
    : null
}

export function groupDispatchOrders(orders: PlanificacionStoredOrder[]) {
  const grouped = new Map<number, PlanificacionStoredOrder[]>()
  for (const o of orders) {
    if (!grouped.has(o.truck_id)) grouped.set(o.truck_id, [])
    grouped.get(o.truck_id)!.push(o)
  }
  return Array.from(grouped, ([truckId, rows]) => ({ truckId, rows }))
}

// Mantener solo los camiones que viajan a ORS. Nunca heredar un chofer por posición o nombre.
export function dispatchForOrders(orders: PlanificacionStoredOrder[], drafts?: DispatchByTruck) {
  const result: DispatchByTruck = {}
  for (const { truckId } of groupDispatchOrders(orders)) {
    const draft = drafts?.[truckId]
    result[truckId] = {
      driverUserId: draft?.driverUserId && Number.isSafeInteger(draft.driverUserId) && draft.driverUserId > 0
        ? draft.driverUserId : null,
      planningDate: draft?.planningDate && validDispatchDate(draft.planningDate) ? draft.planningDate : "",
    }
  }
  return result
}

export function hasSameDayTrip(drafts: DispatchByTruck, truckId: number) {
  const draft = drafts[truckId]
  return Boolean(draft?.driverUserId && draft.planningDate && Object.entries(drafts).some(
    ([id, other]) => Number(id) !== truckId && other.driverUserId === draft.driverUserId
      && other.planningDate === draft.planningDate,
  ))
}
