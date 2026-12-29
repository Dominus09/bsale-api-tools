import { afterEach, describe, expect, it, vi } from "vitest"
import { postDistribuidoraPlanificacionOrsRoutes } from "./api"
import { dispatchMetrics, dispatchOrders, OrsUnavailableError, orsConfirmationMode } from "./ors-confirmation"

const camion = "Camión de prueba"
const sessionId = "sesion-de-prueba"
const failure = { camion, sessionId, unavailable: true }
const retry = { camion, sessionId, failure, hasStops: true, loading: false, hasRoute: false }
const orders = Array.from({ length: 23 }, (_, i) => ({
  camion, truck_id: 1, document_id: 100 - i, stop_index: 23 - i,
  client_id: 500 + i % 20, has_georef: i % 6 !== 0, lat: -40, lng: -70,
}))
const query = () => postDistribuidoraPlanificacionOrsRoutes({
  planSessionId: sessionId,
  routes: [{ camion, truck_id: 1, stops: [{ document_id: 100, lat: -40, lng: -70 }] }],
})
afterEach(() => vi.unstubAllGlobals())

describe("Confirmación desde el mapa", () => {
  it.each([408, 429, 500, 502, 503, 504])("ofrece contingencia ante HTTP %i", async (status) => {
    vi.stubGlobal("fetch", async () => new Response("<html>error</html>", { status }))
    await expect(query()).rejects.toBeInstanceOf(OrsUnavailableError)
  })

  it.each([400, 401, 403, 409, 422])("mantiene el bloqueo ante HTTP %i", async (status) => {
    vi.stubGlobal("fetch", async () => new Response(null, { status }))
    const error = await query().catch((e: unknown) => e)
    expect(error).toBeInstanceOf(Error)
    expect(error).not.toBeInstanceOf(OrsUnavailableError)
  })

  it("no confunde una solicitud cancelada por cambio de camión con una caída", async () => {
    const signal = AbortSignal.abort()
    vi.stubGlobal("fetch", async () => { throw new DOMException("cancelada", "AbortError") })
    const err = await postDistribuidoraPlanificacionOrsRoutes({ routes: [], signal }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(Error)
    expect(err).not.toBeInstanceOf(OrsUnavailableError)
  })

  it("solo usa contingencia para la sesión y el camión afectados, nunca mientras calcula", () => {
    expect(orsConfirmationMode(retry)).toBe("manual")
    expect(orsConfirmationMode({ ...retry, loading: true })).toBe("blocked")
    expect(orsConfirmationMode({ ...retry, camion: "Otro" })).toBe("blocked")
    expect(orsConfirmationMode({ ...retry, sessionId: "otra" })).toBe("blocked")
    expect(orsConfirmationMode({ ...retry, failure: { ...failure, unavailable: false } })).toBe("blocked")
    expect(orsConfirmationMode({ ...retry, failure: null })).toBe("blocked")
    expect(orsConfirmationMode({ ...retry, failure: null, hasStops: false })).toBe("manual")
    expect(orsConfirmationMode({ ...retry, failure: null, hasRoute: true })).toBe("calculated")
  })

  it("conserva las 23 OC en orden de carga, sin inventar coordenadas ni métricas", () => {
    const rows = dispatchOrders(orders, true)
    expect(rows.map(r => r.oc_document_id)).toEqual(orders.map(o => o.document_id))
    expect(rows.map(r => r.route_order)).toEqual(orders.map((_, i) => i + 1))
    expect(rows.filter(r => r.lat === null && r.lng === null)).toHaveLength(4)
    expect(rows.filter(r => r.lat === -40 && r.lng === -70)).toHaveLength(19)
    expect(dispatchMetrics(null, 1800)).toMatchObject({
      ors_metrics_calculated: false, km_total: null, duration_min: null,
      liters_estimated: null, route_geometry: null, total_route_cost_clp: 0,
    })
  })

  it("si ORS se recupera conserva el orden optimizado y deja las OC sin GPS al final", () => {
    const rows = dispatchOrders(orders, false)
    expect(rows.slice(-4).map(r => r.oc_document_id)).toEqual([100, 94, 88, 82])
    expect(rows[0].oc_document_id).toBe(78)
    const geometry = { type: "LineString", coordinates: [[-70, -40], [-70, -41]] }
    const route = {
      camion, distance_km: 125, duration_min: 90, geometry, coordinates: geometry.coordinates,
      crew_cost_clp: 1500, fuel_cost_clp: 3000,
    }
    expect(dispatchMetrics(route, 600)).toMatchObject({
      ors_metrics_calculated: true, km_total: 125, duration_min: 90,
      liters_estimated: 0, route_geometry: geometry, total_route_cost_clp: 5100,
    })
  })
})
