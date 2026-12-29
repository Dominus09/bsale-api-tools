import type { DistribuidoraPlanificacionOrsRoute } from "./api"
import type { PlanificacionStoredOrder } from "./planificacion-despacho-storage"
import { orderHasGeo } from "./planificacion-geo"

export class OrsUnavailableError extends Error {}

export function orsConfirmationMode(state: {
  loading: boolean
  hasStops: boolean
  hasRoute: boolean
  failure: { camion: string; sessionId: string | null; unavailable: boolean } | null
  camion: string | null
  sessionId: string | null
}) {
  const { loading, hasStops, hasRoute, failure, camion, sessionId } = state
  if (loading || !camion || !sessionId) return "blocked"
  if (failure) {
    return failure.unavailable && failure.camion === camion && failure.sessionId === sessionId
      ? "manual" : "blocked"
  }
  if (!hasStops) return "manual"
  return hasRoute ? "calculated" : "blocked"
}

// Sin trazado se mantiene la secuencia de la carga, incluidas las OC sin coordenadas.
// Con ORS, las OC pendientes de GPS siguen al último punto optimizado.
export function dispatchOrders(orders: PlanificacionStoredOrder[], manual: boolean) {
  let last = manual ? 0 : orders.reduce((n, o) => orderHasGeo(o) ? Math.max(n, o.stop_index) : n, 0)
  const rows = orders.map((o, i) => {
    const geo = orderHasGeo(o)
    return {
      oc_document_id: o.document_id,
      oc_number: o.oc ?? null,
      route_order: manual ? i + 1 : geo ? o.stop_index : ++last,
      client_id: o.client_id ?? null,
      client_name: o.nombre_fantasia ?? null,
      city: o.municipality ?? null,
      address: o.direccion ?? null,
      oc_total_amount: o.total_amount ?? null,
      lat: geo ? o.lat : null,
      lng: geo ? o.lng : null,
    }
  })
  return rows.sort((a, b) => a.route_order - b.route_order)
}

export function dispatchMetrics(route: DistribuidoraPlanificacionOrsRoute | null, manualCosts: number) {
  const fuel = route?.fuel_cost_clp ?? 0
  const crew = route?.crew_cost_clp ?? 0
  return {
    ors_metrics_calculated: !!route,
    km_total: route?.distance_km ?? null,
    duration_min: route?.duration_min ?? null,
    liters_estimated: route ? route.liters_estimated ?? 0 : null,
    route_geometry: route?.geometry ?? null,
    driver_cost_clp: route?.driver_cost_clp ?? 0,
    assistant_cost_clp: route?.assistant_cost_clp ?? 0,
    fuel_cost_clp: fuel,
    toll_cost_clp: route?.cost_breakdown?.toll_clp ?? 0,
    crew_cost_clp: crew,
    total_route_cost_clp: route ? fuel + crew + manualCosts : 0,
  }
}
