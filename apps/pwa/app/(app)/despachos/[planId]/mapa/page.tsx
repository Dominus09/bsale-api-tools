"use client"

import { AppLink as Link } from "@/components/app-link"
import { useParams } from "next/navigation"
import { useCallback, useEffect, useMemo, useRef, useState } from "react"
import { DeliveryMap } from "@/components/delivery-map"
import { attention, distanceTo, isManaged, localLabel, nextStop, numberStops, orderedStops, stopLabel } from "@/lib/driver-route"
import { useRouteRecords } from "@/lib/use-route-records"
import {
  ApiError,
  getMyMapa,
  type DriverRoad,
  type DriverMapClientNoGps,
  type DriverMapMarker,
} from "@/lib/api"
import { getSessionUserId } from "@/lib/auth"
import { moneyCLP } from "@/lib/delivery-flow"
import { formatDistanceM } from "@/lib/geo"
import { driverObservations } from "@/lib/clients-list-safe"
import { mapDocumentAmount } from "@/lib/plan-buckets"
import { buildAddressSearchUrl } from "@/lib/navigation"
import { resolveSemaphore, validationLabelEs } from "@/lib/semaphore"

type UserLoc = { lat: number; lng: number; accuracy: number | null }

const GEO_PREF_KEY = "pwa.mapa.liveGps"

type SortMode = "near" | "route"

export default function MapaPage() {
  const params = useParams()
  const planId = Number(params.planId)
  const [route, setRoute] = useState<DriverRoad | null>(null)
  const [markers, setMarkers] = useState<DriverMapMarker[]>([])
  const [withoutGps, setWithoutGps] = useState<DriverMapClientNoGps[]>([])
  const [summary, setSummary] = useState<{
    clients: number
    with_coordinates: number
    without_coordinates: number
  } | null>(null)
  const { local, revision } = useRouteRecords(planId)
  const [mapEmptyMsg, setMapEmptyMsg] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(true)
  const [userLoc, setUserLoc] = useState<UserLoc | null>(null)
  const [geoNote, setGeoNote] = useState<string | null>(null)
  const [liveGps, setLiveGps] = useState(false)
  const [selectedKey, setSelectedKey] = useState<string | null>(null)
  const [sortMode, setSortMode] = useState<SortMode>("route")
  const watchRef = useRef<number | null>(null)
  useEffect(() => {
    const uid = getSessionUserId()
    let cancelled = false
    async function loadMap() {
      if (!Number.isFinite(planId) || planId < 1) {
        setError("Despacho inválido")
        setLoading(false)
        return
      }
      setLoading(true)
      try {
        const data = await getMyMapa(planId)
        if (cancelled || uid !== getSessionUserId()) return
        setRoute(data.route_geometry ?? null)
        setMarkers(numberStops(data.markers || [], data.without_gps))
        setWithoutGps(numberStops(data.without_gps || [], data.markers))
        setSummary(data.summary || null)
        setMapEmptyMsg(data.map_empty_state?.message_es || data.empty_state?.message_es || null)
        setError(null)
      } catch (err) {
        if (cancelled || uid !== getSessionUserId()) return
        if (!navigator.onLine) {
          setError("Sin conexión. Usa la lista descargada para seguir el recorrido.")
        } else if (err instanceof ApiError && [401, 403, 404].includes(err.status)) {
          setRoute(null)
          setMarkers([])
          setWithoutGps([])
          setSummary(null)
          setError("Despacho no autorizado o no encontrado.")
        } else {
          setError(err instanceof ApiError ? err.message : "Error al cargar mapa")
        }
      } finally {
        if (!cancelled) setLoading(false)
      }
    }
    void loadMap()
    return () => { cancelled = true }
  }, [planId, revision])

  const stopWatch = useCallback(() => {
    if (watchRef.current != null && navigator.geolocation) {
      navigator.geolocation.clearWatch(watchRef.current)
    }
    watchRef.current = null
  }, [])

  const startWatch = useCallback(() => {
    if (!navigator.geolocation) {
      setGeoNote("Este dispositivo no soporta geolocalización.")
      return
    }
    stopWatch()
    setGeoNote(null)
    watchRef.current = navigator.geolocation.watchPosition(
      (pos) => {
        const loc: UserLoc = {
          lat: pos.coords.latitude,
          lng: pos.coords.longitude,
          accuracy: pos.coords.accuracy ?? null,
        }
        setUserLoc(loc)
        setLiveGps(true)
        try {
          sessionStorage.setItem(GEO_PREF_KEY, "1")
        } catch {
          /* ignore */
        }
        if (pos.coords.accuracy != null && pos.coords.accuracy > 80) {
          setGeoNote(`Señal imprecisa (~${Math.round(pos.coords.accuracy)} m).`)
        } else {
          setGeoNote(null)
        }
      },
      (err) => {
        setLiveGps(false)
        setUserLoc(null)
        setGeoNote(
          err.code === err.PERMISSION_DENIED
            ? "Permiso de ubicación denegado. Actívelo para ver su posición."
            : "No se pudo obtener la ubicación (sin señal o timeout).",
        )
      },
      { enableHighAccuracy: true, timeout: 15000, maximumAge: 10000 },
    )
  }, [stopWatch])

  useEffect(() => {
    let pref = false
    try {
      pref = sessionStorage.getItem(GEO_PREF_KEY) === "1"
    } catch {
      pref = false
    }
    if (pref) startWatch()
    return () => stopWatch()
  }, [startWatch, stopWatch])

  // El GPS actualiza solo la recomendación en el teléfono. Los pines mantienen
  // el número del plan y no se reconstruye el mapa en cada movimiento.
  const stops = useMemo(() => [...markers, ...withoutGps], [markers, withoutGps])
  const rows = useMemo(() => orderedStops(stops, sortMode === "near" ? userLoc : null), [stops, userLoc, sortMode])
  const managed = stops.filter(isManaged).length
  const selected = markers.find(m => m.customer_key === selectedKey)
  const selectedLocal = selected ? local.get(selected.customer_key) : null
  const fichaHref = selected
    ? `/despachos/${planId}/clientes/${encodeURIComponent(selected.customer_key)}`
    : null
  const amount = selected ? mapDocumentAmount(selected) : null
  const selectedNotes = driverObservations(selected?.observations)
  const distLabel = formatDistanceM(selected ? distanceTo(selected, userLoc) : null)

  const next = nextStop(rows, local)
  const nextHref = next?.customer_key
    ? `/despachos/${planId}/clientes/${encodeURIComponent(next.customer_key)}`
    : null
  const nextMarker = markers.find(m => m.customer_key === next?.customer_key)
  const nextDistance = formatDistanceM(nextMarker ? distanceTo(nextMarker, userLoc) : null)
  const nextReason = next && attention(next) === "in_progress" ? "Retomar atención" :
    sortMode === "near" && nextDistance ? "Más cercano" : "Siguiente en ruta"

  const withGpsN = summary?.with_coordinates ?? markers.length
  const withoutGpsN = summary?.without_coordinates ?? withoutGps.length
  const totalN = summary?.clients ?? withGpsN + withoutGpsN

  function selectNextPending() {
    if (!next) return
    if (nextMarker) {
      setSelectedKey(next.customer_key)
      return
    }
    setSelectedKey(null)
    document.getElementById("no-gps-" + encodeURIComponent(next.customer_key))
      ?.scrollIntoView({ behavior: "smooth", block: "center" })
  }

  return (
    <div className="stack-gap driver-map-page">
      <div className="despacho-hero-head driver-screen-heading">
        <div>
          <h2 className="section-title" style={{ marginBottom: 2 }}>
            Mapa del despacho
          </h2>
          <p className="muted" style={{ margin: 0, fontSize: "0.8rem" }}>
            {withGpsN} con GPS · {withoutGpsN} sin ubicación
            {totalN ? ` · ${totalN} en recorrido` : ""}
            {sortMode === "near" && userLoc ? " · cercanía geográfica" : " · orden de ruta"}
          </p>
        </div>
        <button
          type="button"
          className={`btn btn-compact ${liveGps ? "btn-secondary" : "btn-primary"}`}
          onClick={() => {
            if (liveGps) {
              stopWatch()
              setLiveGps(false)
              setUserLoc(null)
              setSortMode("route")
              try {
                sessionStorage.removeItem(GEO_PREF_KEY)
              } catch {
                /* ignore */
              }
              setGeoNote("Ubicación en vivo desactivada.")
            } else {
              startWatch()
            }
          }}
        >
          {liveGps ? "GPS on" : "Mi GPS"}
        </button>
      </div>

      <div className="filter-chips" role="group" aria-label="Orden del mapa">
        <button
          type="button"
          className={`filter-chip${sortMode === "route" ? " active" : ""}`}
          aria-pressed={sortMode === "route"}
          onClick={() => {
            setSortMode("route")
            setSelectedKey(null)
          }}
        >
          Orden de ruta
        </button>
        <button
          type="button"
          className={`filter-chip${sortMode === "near" ? " active" : ""}`}
          aria-pressed={sortMode === "near"}
          onClick={() => {
            setSortMode("near")
            setSelectedKey(null)
            if (!userLoc) startWatch()
          }}
        >
          Más cercanos
        </button>
        <button
          type="button"
          className="filter-chip"
          onClick={() => selectNextPending()}
          disabled={!next}
        >
          Ver siguiente
        </button>
      </div>

      {sortMode === "near" && withoutGpsN > 0 ? (
        <div className="banner banner-info" style={{ fontSize: "0.82rem" }}>
          Cercanía solo ordena clientes con GPS. {withoutGpsN} sin ubicación
          permanecen en la sección inferior (orden de ruta).
        </div>
      ) : null}

      {geoNote ? <div className="banner banner-info">{geoNote}</div> : null}
      {error ? <div className="banner banner-error">{error}
        <Link className="btn btn-secondary" href={`/despachos/${planId}/clientes`}>Ver lista de clientes</Link>
      </div> : null}

      {loading && markers.length === 0 && withoutGps.length === 0 ? (
        <div className="empty">Cargando mapa…</div>
      ) : null}

      {!!markers.length && <div className="driver-list-count">
        {route ? route.coverage === "partial" ? "Trazado parcial · solo paradas con GPS" : "Trazado planificado"
          : "Solo paradas · sin trazado vial disponible"}
      </div>}
      {markers.length > 0 ? (
        <div className="map-stage">
          <div className="route-progress-overlay" role="status">{managed}/{stops.length} gestionados</div>
          <DeliveryMap
            markers={markers}
            route={route}
            userLocation={userLoc}
            selectedKey={selectedKey}
            onSelect={(key) => setSelectedKey(key)}
            clientesHref={`/despachos/${planId}/clientes`}
          />

          {selected ? (
            <div className="map-sheet driver-map-selected" role="region" aria-label="Cliente seleccionado">
              <div className="map-sheet-handle" aria-hidden />
              <div className="despacho-hero-head">
                <h3 className="map-sheet-title">
                  {stopLabel(selected) && <span className="client-stop">{stopLabel(selected)}</span>}
                  {selected.client_name || "Cliente"}
                </h3>
                <button
                  type="button"
                  className="btn btn-ghost btn-compact"
                  onClick={() => setSelectedKey(null)}
                  aria-label="Cerrar"
                >
                  ✕
                </button>
              </div>
              <p className="muted" style={{ margin: "4px 0 0", fontSize: "0.85rem" }}>
                {[selected.address, selected.city].filter(Boolean).join(", ") || "Sin dirección"}
              </p>
              <div className="map-sheet-meta">
                {(() => {
                  const sem = resolveSemaphore({
                    status: selected.attention_status,
                    resultReason: selected.result_reason,
                    semaphoreColor: selected.semaphore_color,
                    attentionLabel: selected.attention_label_es,
                  })
                  const val = validationLabelEs(selected.closure_review_status)
                  return (
                    <>
                      {selectedLocal ? <span className="pill pill-warn">{localLabel(selectedLocal)}</span> :
                        <span className={`sem-pill ${sem.cssClass}`}>{sem.labelEs}</span>}
                      {val ? (
                        <span
                          className={`pill${
                            selected.closure_review_status === "pending_review"
                              ? " pill-warn"
                              : ""
                          }`}
                        >
                          {val}
                        </span>
                      ) : null}
                    </>
                  )
                })()}
                {distLabel ? (
                  <span className="pill">
                    {distLabel}
                    <span className="muted"> · en línea recta</span>
                  </span>
                ) : null}
                <span className="pill">
                  {selected.document_count} doc{selected.document_count === 1 ? "" : "s"}
                </span>
                <span className="pill">
                  {amount != null ? "Total documentos " + moneyCLP(amount) : "Revisar ficha"}
                </span>
                <span className="pill pill-ok">GPS disponible</span>
              </div>
              {selectedNotes ? (
                <div className="obs-block">{selectedNotes}</div>
              ) : null}
              <div className="btn-row" style={{ marginTop: 12 }}>
                {fichaHref ? (
                  <Link href={fichaHref} className="btn btn-secondary" style={{ textAlign: "center" }}>
                    Ver ficha
                  </Link>
                ) : null}
                {selected.navigation?.google_maps_url ? (
                  <a
                    href={selected.navigation.google_maps_url}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="btn btn-primary"
                    style={{ textAlign: "center" }}
                  >
                    Navegar
                  </a>
                ) : null}
              </div>
            </div>
          ) : next && nextHref ? (
            <div className="map-sheet driver-map-next" role="region" aria-label="Siguiente cliente pendiente">
              <div className="map-sheet-handle" aria-hidden />
              <p className="muted" style={{ margin: 0, fontSize: "0.75rem" }}>
                {nextReason}{stopLabel(next) && " · Parada " + stopLabel(next)}
                {nextMarker ? (nextDistance && " · " + nextDistance + " en línea recta") : " · sin GPS"}
              </p>
              <h3 className="map-sheet-title" style={{ marginTop: 4 }}>
                {next.client_name || "Cliente"}
              </h3>
              <p className="driver-small-note">{[next.address, next.city].filter(Boolean).join(", ")}</p>
              <div className="btn-row" style={{ marginTop: 10 }}>
                {nextMarker?.navigation?.google_maps_url ? (
                  <a className="btn btn-secondary" target="_blank" rel="noopener noreferrer" href={nextMarker.navigation.google_maps_url}>Navegar</a>
                ) : null}
                <Link href={nextHref} className="btn btn-primary" style={{ textAlign: "center" }}>
                  Ir a ficha
                </Link>
              </div>
            </div>
          ) : null}
        </div>
      ) : !loading && !error ? (
        <div className="card">
          <p style={{ marginTop: 0 }}>
            {mapEmptyMsg || "Sin clientes georreferenciados en el mapa."}
          </p>
          {withoutGps.length === 0 ? (
            <Link
              href={`/despachos/${planId}/clientes`}
              className="btn btn-primary"
              style={{ textAlign: "center" }}
            >
              Ir a lista de clientes
            </Link>
          ) : null}
        </div>
      ) : null}

      {withoutGps.length > 0 ? (
        <section
          id="clientes-sin-gps"
          className="no-gps-section"
          aria-label="Clientes sin georreferencia"
        >
          <div className="despacho-hero-head">
            <div>
              <h3 className="section-title" style={{ marginBottom: 2 }}>
                Clientes sin georreferencia
              </h3>
              <p className="muted" style={{ margin: 0, fontSize: "0.78rem" }}>
                Siguen en el recorrido. No se inventan coordenadas ni distancias.
              </p>
            </div>
            <span className="pill">{withoutGps.length}</span>
          </div>
          <div className="stack-gap">
            {withoutGps.map((c) => {
              const sem = resolveSemaphore({
                status: c.attention_status,
                resultReason: c.result_reason,
                semaphoreColor: c.semaphore_color,
                attentionLabel: c.attention_label_es,
              })
              const val = validationLabelEs(c.closure_review_status)
              const ficha = `/despachos/${planId}/clientes/${encodeURIComponent(c.customer_key)}`
              const addrUrl = buildAddressSearchUrl({
                address: c.address,
                city: c.city,
                clientName: c.client_name,
              })
              const amt = mapDocumentAmount(c)
              const obs = driverObservations(c.observations)
              return (
                <div key={c.customer_key} id={"no-gps-" + encodeURIComponent(c.customer_key)}
                  className="card no-gps-card" data-next={next?.customer_key === c.customer_key}>
                  <div className="despacho-hero-head">
                    <h3 className="map-sheet-title" style={{ fontSize: "1rem" }}>
                      {stopLabel(c) ? (
                        <span className="client-stop">{stopLabel(c)}</span>
                      ) : null}
                      {c.client_name || "Cliente"}
                    </h3>
                    <span className="pill">Sin GPS</span>
                  </div>
                  <p className="muted" style={{ margin: "4px 0 0", fontSize: "0.85rem" }}>
                    {[c.address, c.city].filter(Boolean).join(", ") || "Sin dirección"}
                  </p>
                  <div className="map-sheet-meta">
                    {local.has(c.customer_key) ? <span className="pill pill-warn">{localLabel(local.get(c.customer_key)!)}</span> :
                      <span className={`sem-pill ${sem.cssClass}`}>{sem.labelEs}</span>}
                    {val ? (
                      <span
                        className={`pill${
                          c.closure_review_status === "pending_review" ? " pill-warn" : ""
                        }`}
                      >
                        {val}
                      </span>
                    ) : null}
                    <span className="pill">
                      {c.document_count} doc{c.document_count === 1 ? "" : "s"}
                    </span>
                    <span className="pill">{amt != null ? "Total documentos " + moneyCLP(amt) : "Revisar ficha"}</span>
                  </div>
                  {obs ? <div className="obs-block">{obs}</div> : null}
                  <p className="muted" style={{ margin: "8px 0 0", fontSize: "0.72rem" }}>
                    {c.location_note_es ||
                      "Ubicación no verificada. Buscar dirección es estimado."}
                  </p>
                  <div className="btn-row" style={{ marginTop: 10 }}>
                    <Link href={ficha} className="btn btn-secondary" style={{ textAlign: "center" }}>
                      Ver ficha
                    </Link>
                    {addrUrl ? (
                      <a
                        href={addrUrl}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="btn btn-primary"
                        style={{ textAlign: "center" }}
                      >
                        Ver dirección
                      </a>
                    ) : null}
                  </div>
                </div>
              )
            })}
          </div>
        </section>
      ) : null}
    </div>
  )
}
