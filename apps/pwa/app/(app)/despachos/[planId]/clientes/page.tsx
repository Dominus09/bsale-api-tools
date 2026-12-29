"use client"

import { useParams } from "next/navigation"
import { useEffect, useMemo, useState } from "react"
import { AppLink } from "@/components/app-link"
import { OfflineOutboxPanel } from "@/components/offline-outbox-panel"
import { ApiError, listMyClientes } from "@/lib/api"
import { getSessionUserId } from "@/lib/auth"
import { moneyCLP } from "@/lib/delivery-flow"
import { formatDistanceM } from "@/lib/geo"
import { asAmount } from "@/lib/money-display"
import { normalizeClientCards, type SafeClientCard } from "@/lib/clients-list-safe"
import { attention, destinationLink, stopNames, isIncident, isManaged, localLabel, matchesStop, nextStop, numberStops, orderedStops, stopLabel, type Origin } from "@/lib/driver-route"
import { useRouteRecords } from "@/lib/use-route-records"
import styles from "./locate.module.css"
import { isDeviceOffline, readOfflineClients } from "@/lib/offline-load"
import { formatSyncedAt } from "@/lib/offline-store"
import { setActivePlanId } from "@/lib/active-plan"
import { offlineSyncRuntime } from "@/lib/offline-sync-runtime"
import { refreshOfflineV2PilotAuthorization } from "@/lib/offline-v2-pilot-auth"
import { resolveSemaphore, validationLabelEs } from "@/lib/semaphore"

type Filter = "all" | "pending" | "in_progress" | "managed" | "incidents" | "local"
type SortMode = "route" | "near" | "name"

function NextStop({ stop, planId, near }: { stop: SafeClientCard; planId: number; near: boolean }) {
  const number = stopLabel(stop)
  const resume = attention(stop) === "in_progress"
  const nav = destinationLink(stop)
  const { title, subtitle } = stopNames(stop)
  return (
    <section className="card route-next-stop" aria-label="Próxima parada">
      <div className="driver-eyebrow">
        {resume ? "Retomar atención" : near && nav?.gps ? "Pendiente más cercano" : "Siguiente pendiente"}
        {number ? " · Parada " + number : ""}
      </div>
      <h3>{title}</h3>
      {subtitle && <p className={styles.legal}>{subtitle}</p>}
      <p>{[stop.address, stop.city].filter(Boolean).join(", ") || "Sin dirección"}</p>
      {stop.observations && <p className="route-obs">{stop.observations}</p>}
      {!nav?.gps && <p className="route-obs">{nav ? "Sin GPS. Confirma la dirección antes de ir." : "Sin ubicación. Revisa el contacto en la ficha."}</p>}
      <div className="btn-row">
        {nav && <a href={nav.href} target="_blank" rel="noopener noreferrer" className="btn btn-secondary">
          {nav.label}
        </a>}
        <AppLink className="btn btn-primary" href={`/despachos/${planId}/clientes/${encodeURIComponent(stop.customer_key)}`}>
          {resume ? "Retomar" : "Abrir ficha"}
        </AppLink>
      </div>
    </section>
  )
}

export default function ClientesPage() {
  const planId = Number(useParams().planId)
  const [items, setItems] = useState<SafeClientCard[]>([])
  const [q, setQ] = useState("")
  const [error, setError] = useState<string | null>(null)
  const [warning, setWarning] = useState<string | null>(null)
  const [loading, setLoading] = useState(true)
  const [filter, setFilter] = useState<Filter>("all")
  const [sortMode, setSortMode] = useState<SortMode>("route")
  const [origin, setOrigin] = useState<Origin | null>(null)
  const [gpsError, setGpsError] = useState(false)
  const [snapshot, setSnapshot] = useState<string | null>(null)
  const [outboxOpen, setOutboxOpen] = useState(false)
  const [reload, setReload] = useState(0)
  const { local, revision } = useRouteRecords(planId, snapshot)

  useEffect(() => {
    if (!Number.isFinite(planId) || planId < 1) {
      setError("Despacho inválido")
      setLoading(false)
      return
    }
    const uid = getSessionUserId()
    let cancelled = false
    const current = () => !cancelled && uid === getSessionUserId()
    function apply(raw: unknown, incomplete = false) {
      const { items: cards, skipped } = normalizeClientCards(raw)
      setItems(numberStops(cards))
      setWarning(incomplete || skipped ? "Listado incompleto. Actualiza antes de cerrar el recorrido." : null)
      setError(null)
      setLoading(false)
    }
    async function load() {
      // IDB-FIRST. Revalidar en background sin bloquear la consulta de la ruta descargada.
      const cached = await readOfflineClients(planId)
      if (!current()) return
      const hasLocal = cached.status === "success"
      if (hasLocal) {
        apply(cached.items, cached.incomplete)
        setSnapshot(cached.syncedAt || "local")
      }
      if (isDeviceOffline()) {
        if (!hasLocal) setError(cached.message)
        return
      }
      try {
        const data = await listMyClientes(planId)
        if (!current()) return
        apply(data.items, data.summary?.clients != null && data.summary.clients !== data.items.length)
        setSnapshot(null)
        if (uid) {
          setActivePlanId(uid, planId)
          void refreshOfflineV2PilotAuthorization(planId)
          const state = offlineSyncRuntime.getState()
          if (!hasLocal && state.phase !== "syncing" && (state.priority?.planId === planId || state.plan?.id === planId)) {
            void offlineSyncRuntime.syncPlan(planId, { force: false, plan: state.plan?.id === planId ? state.plan : undefined })
              .catch(() => undefined)
          }
        }
      } catch (err) {
        if (!current()) return
        if (err instanceof ApiError && [401, 403, 404].includes(err.status)) {
          setItems([])
          setSnapshot(null)
          setError("Despacho no autorizado o no encontrado.")
        } else if (!hasLocal) setError(err instanceof ApiError ? err.message : "Error al cargar clientes")
      }
    }
    void load().finally(() => { if (current()) setLoading(false) })
    return () => { cancelled = true }
  }, [planId, revision, reload])

  useEffect(() => {
    if (sortMode !== "near") return
    setGpsError(false)
    if (!navigator.geolocation) { setGpsError(true); return }
    const id = navigator.geolocation.watchPosition(
      pos => {
        setGpsError(false)
        setOrigin({ lat: pos.coords.latitude, lng: pos.coords.longitude })
      },
      () => { setOrigin(null); setGpsError(true) },
      { enableHighAccuracy: true, maximumAge: 10000, timeout: 15000 },
    )
    return () => navigator.geolocation.clearWatch(id)
  }, [sortMode])

  const rows = useMemo(() => orderedStops(items, sortMode === "near" ? origin : null), [items, origin, sortMode])
  const next = nextStop(rows, local)
  const unresolved = (c: SafeClientCard) => local.has(c.customer_key) && !local.get(c.customer_key)?.server_confirmed
  const filters = {
    all: (_: SafeClientCard) => true,
    pending: (c: SafeClientCard) => !local.has(c.customer_key) && !isManaged(c) && attention(c) !== "in_progress",
    in_progress: (c: SafeClientCard) => !local.has(c.customer_key) && attention(c) === "in_progress",
    managed: (c: SafeClientCard) => isManaged(c) || Boolean(local.get(c.customer_key)?.server_confirmed),
    incidents: (c: SafeClientCard) => isIncident(c) || local.get(c.customer_key)?.op_type === "closed_store",
    local: unresolved,
  }
  const filterOptions: [Filter, string][] = [
    ["all", "Todos"], ["pending", "Pendientes"], ["in_progress", "En atención"],
    ["local", "Por enviar"], ["incidents", "Incidencias"], ["managed", "Gestionados"],
  ]
  const pending = items.filter(filters.pending).length + items.filter(filters.in_progress).length
  const waiting = items.filter(unresolved).length
  const complete = items.filter(c => attention(c) === "completed" ||
    (local.get(c.customer_key)?.server_confirmed && local.get(c.customer_key)?.op_type === "complete_delivery")).length
  const partial = items.filter(c => attention(c) === "partial").length
  const notDelivered = items.filter(c => attention(c) === "not_delivered" ||
    (local.get(c.customer_key)?.server_confirmed && local.get(c.customer_key)?.op_type === "closed_store")).length

  // Conservar búsquedas ampliadas (vendedor, teléfono, RUT) sin guardar ese índice en el teléfono.
  const [expanded, setExpanded] = useState<{ query: string; keys: Set<string> } | null>(null)
  useEffect(() => {
    const query = q.trim()
    setExpanded(null)
    if (!query || snapshot || isDeviceOffline() || !items.length) return
    let cancelled = false
    const timer = window.setTimeout(() => {
      void listMyClientes(planId, query).then(data => {
        if (!cancelled) setExpanded({ query, keys: new Set(data.items.map(c => c.customer_key)) })
      }).catch(() => undefined)
    }, 450)
    return () => { cancelled = true; window.clearTimeout(timer) }
  }, [q, snapshot, planId, items])
  const searching = Boolean(q.trim())
  const visible = rows.filter(({ c }) => (searching || filters[filter](c)) && (matchesStop(c, q) ||
    (expanded?.query === q.trim() && expanded.keys.has(c.customer_key))))
  if (sortMode === "name") visible.sort((a, b) => stopNames(a.c).title.localeCompare(stopNames(b.c).title, "es"))

  return (
    <div className="stack-gap driver-clients">
      <div className="driver-screen-heading">
        <div className="driver-eyebrow">Recorrido · {items.length} clientes</div>
        <h2 className="section-title">{loading ? "Clientes" : pending ? `${pending} por atender` :
          !items.length || warning ? "Clientes" : waiting ? "Falta sincronizar" : "Recorrido gestionado"}</h2>
        {items.length > 0 && <div className="route-results" aria-label="Resultados registrados">
          <span><strong>{complete}</strong> completas</span>
          <span><strong>{partial}</strong> parciales</span>
          <span><strong>{notDelivered}</strong> no entregadas</span>
        </div>}
      </div>
      {snapshot && <div className="route-snapshot">
        <span>Datos guardados {snapshot !== "local" ? "· " + formatSyncedAt(snapshot) : ""}</span>
        <button type="button" className="btn btn-compact btn-ghost" onClick={() => setReload(n => n + 1)}>Actualizar</button>
      </div>}
      {error && <div className="banner banner-error">{error}</div>}
      {warning && <div className="banner banner-info">{warning}</div>}
      {waiting > 0 && <button type="button" className="btn btn-secondary route-waiting" onClick={() => setOutboxOpen(true)}>
        {waiting} sin confirmar · Revisar envíos
      </button>}
      <OfflineOutboxPanel open={outboxOpen} onClose={() => setOutboxOpen(false)} />
      <form role="search" className={styles.search} onSubmit={e => {
        e.preventDefault()
        e.currentTarget.querySelector("input")?.blur()
      }}>
        <svg width="20" height="20" viewBox="0 0 24 24" stroke="currentColor" fill="none" strokeWidth="2" aria-hidden>
          <circle cx="10" cy="10" r="7" /><path d="m15 15 6 6" />
        </svg>
        <input id="client-search" type="search" aria-label="Buscar cliente, dirección, folio u OC"
          value={q} onChange={e => setQ(e.target.value)} placeholder="Cliente, dirección, folio u OC"
          autoComplete="off" enterKeyHint="search" spellCheck={false} />
        {q && <button type="button" aria-label="Borrar búsqueda" onClick={() => setQ("")}>×</button>}
      </form>
      {next && !searching && (filter === "all" || filter === "pending" || filter === "in_progress") &&
        <NextStop stop={next} planId={planId} near={sortMode === "near" && Boolean(origin)} />}

      {searching ? (
        <p className="driver-list-count" aria-live="polite">{visible.length} {visible.length === 1 ? "coincidencia" : "coincidencias"} en toda la ruta</p>
      ) : <>
        <div className="filter-chips" role="group" aria-label="Filtro de clientes">
          {filterOptions.map(([key, label]) => {
            const count = items.filter(filters[key]).length
            if (count === 0 && (key === "local" || key === "in_progress") && filter !== key) return null
            return <button key={key} type="button" className={`filter-chip${filter === key ? " active" : ""}`}
              aria-pressed={filter === key} onClick={() => setFilter(key)}>{label} ({count})</button>
          })}
        </div>
        <div className="route-order-bar">
          <p className="driver-list-count" aria-live="polite">{visible.length} en esta vista</p>
          <select aria-label="Orden de clientes" value={sortMode} onChange={e => {
            setOrigin(null)
            setSortMode(e.target.value as SortMode)
          }}>
            <option value="route">Orden de ruta</option>
            <option value="near">Más cercano</option>
            <option value="name">Nombre</option>
          </select>
        </div>
        {sortMode === "near" && <p className="driver-list-count">
          {gpsError ? "Sin ubicación del teléfono. Se conserva el orden de ruta." :
            !origin ? "Buscando tu ubicación…" : "Distancias en línea recta. Las paradas sin ubicación quedan al final."}
        </p>}
      </>}
      {loading && !items.length && <div className="empty">Cargando clientes…</div>}
      {!loading && !error && !visible.length && <div className="empty">{searching ? "Prueba el nombre del local, una calle o el número de folio." : "Sin clientes para este filtro."}</div>}
      {visible.map(({ c, distance_m }) => {
        const status = attention(c)
        const op = local.get(c.customer_key)
        const amount = asAmount(c.amount_total)
        const dist = formatDistanceM(distance_m)
        const nav = destinationLink(c)
        const { title, subtitle } = stopNames(c)
        const sem = resolveSemaphore({ status, resultReason: c.result_reason, semaphoreColor: c.semaphore_color, attentionLabel: c.attention_label_es })
        const val = validationLabelEs(c.closure_review_status)
        return (
          <article key={c.customer_key} className={`card tap-card client-card driver-client-card ${styles.card}`} data-attention={status}>
            <div className="client-card-head">
              <h3 className="client-card-name">
                <span className="client-stop">{stopLabel(c) ?? "—"}</span>
                <span className="driver-client-name-text">{title}
                  {subtitle && <span className={styles.legal}>{subtitle}</span>}
                </span>
              </h3>
              <span className={`pill${nav?.gps ? " pill-ok" : ""}`}>{dist || (nav?.gps ? "GPS" : "Sin GPS")}</span>
            </div>
            <p className="muted" style={{ margin: "6px 0 0", fontSize: "0.86rem" }}>
              {[c.city, c.address].filter(Boolean).join(" · ") || "Sin dirección"}
            </p>
            <div className="client-card-meta">
              <span>{c.document_numbers.length ? "Folio " + c.document_numbers.join(", ") : c.document_count + " doc."}</span>
              {c.oc_numbers.length > 0 && <span>OC {c.oc_numbers.join(", ")}</span>}
              <span>{amount != null ? moneyCLP(amount) : "Monto —"}</span>
            </div>
            <div className="group-row">
              {(!op || isManaged(c)) && <span className={`sem-pill ${sem.cssClass}`}>{sem.labelEs}</span>}
              {op && <span className={op.server_confirmed ? "pill pill-ok" : "pill pill-warn"}>{localLabel(op)}</span>}
              {val && <span className="pill">{val}</span>}
            </div>
            {c.observations && <div className="obs-block"><strong>Observaciones</strong><div>{c.observations}</div></div>}
            <div className={styles.actions}>
              {nav && !isManaged(c) && !op &&
                <a href={nav.href} target="_blank" rel="noopener noreferrer" className={styles.maps}>
                  {nav.label}
                </a>}
              <AppLink className={styles.open} href={`/despachos/${planId}/clientes/${encodeURIComponent(c.customer_key)}`}>
                {op ? "Consultar registro" : isManaged(c) ? "Ver resultado" : status === "in_progress" ? "Retomar atención" : "Abrir ficha"}
                <span aria-hidden="true">→</span>
              </AppLink>
            </div>
          </article>
        )
      })}
    </div>
  )
}
