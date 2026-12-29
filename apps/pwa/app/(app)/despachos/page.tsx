"use client"

import { useEffect, useMemo, useState } from "react"
import { AppLink } from "@/components/app-link"
import { RouteProgressCard } from "@/components/route-progress-card"
import {
  ApiError,
  getMyDespachoProgress,
  listMyDespachos,
  type DriverDespacho,
  type RouteProgress,
} from "@/lib/api"
import { getSessionUserId } from "@/lib/auth"
import { moneyCLP } from "@/lib/delivery-flow"
import { formatDate, statusLabel } from "@/lib/format"
import { asAmount } from "@/lib/money-display"
import { isDeviceOffline, readOfflineDespachos } from "@/lib/offline-load"
import {
  formatSyncedAt,
  isLikelyOfflineError,
  listOfflineReadyPlans,
  saveOfflineMeta,
  saveOfflinePlans,
  type OfflinePlanReady,
} from "@/lib/offline-store"
import { isOfflineUiReady, loadOfflineBuildInfo } from "@/lib/offline-build"
import { offlineSyncRuntime } from "@/lib/offline-sync-runtime"
import { selectProgressProbeCandidates } from "@/lib/offline-priority"
import styles from "./departure.module.css"
import { partitionPlansByDate, santiagoTodayYmd, planLoadLabel } from "@/lib/plan-buckets"
import { getActivePlanId, setActivePlanId } from "@/lib/active-plan"

function PlanCard(props: {
  plan: DriverDespacho
  hero?: boolean
  compact?: boolean
  cta?: string
  progress?: RouteProgress | null
  offlineReady?: OfflinePlanReady | null
  onPrepareOffline?: (plan: DriverDespacho) => void
  preparing?: boolean
}) {
  const p = props.plan
  const amount = asAmount(p.amount_total)
  const loadLabel = planLoadLabel(p)
  const waiting = loadLabel === "Picking pendiente"
  const docs =
    typeof p.document_count === "number" ? p.document_count : null
  const clients =
    typeof p.client_count === "number" ? p.client_count : null
  const remaining = props.progress?.remaining_clients
  const hasPendingOps =
    props.progress != null &&
    (props.progress.remaining_clients > 0 ||
      (props.progress.by_result?.in_progress || 0) > 0)
  const cta =
    props.cta ||
    (props.compact
      ? hasPendingOps
        ? "Continuar recorrido"
        : "Ver detalle"
      : "Abrir despacho")

  if (props.compact) {
    return (
      <article className="card plan-card-flow history-card-compact">
        <div className="plan-card-body">
          <div className="despacho-hero-head">
            <div>
              <h2 style={{ margin: 0, fontSize: "1rem" }}>
                {p.planning_code || `Plan #${p.id}`}
              </h2>
              <p className="muted" style={{ margin: "2px 0 0", fontSize: "0.78rem" }}>
                {formatDate(p.planning_date)} · {p.route_name || "Sin ruta"}
              </p>
            </div>
            <span className={`pill${p.status === "picking_generated" ? " pill-ok" : ""}`}>
              {statusLabel(p.status)}
            </span>
          </div>
          <div className="client-card-meta plan-card-meta">
            <span>
              {clients ?? "—"} cliente{(clients || 0) === 1 ? "" : "s"}
            </span>
            <span>{docs ?? "—"} doc{(docs || 0) === 1 ? "" : "s"}</span>
            <span className="plan-card-amount">
              {waiting ? loadLabel : amount != null ? moneyCLP(amount) : "Monto —"}
            </span>
          </div>
          {props.progress ? (
            <RouteProgressCard progress={props.progress} variant="compact" />
          ) : null}
          {remaining != null && remaining > 0 && !props.progress ? (
            <p className="muted plan-card-remaining">
              Faltan {remaining} cliente{remaining === 1 ? "" : "s"} por gestionar
            </p>
          ) : null}
          {!waiting && props.offlineReady?.complete ? (
            <p className="muted" style={{ margin: "8px 0 0", fontSize: "0.78rem" }}>
              {p.planning_code || `Plan #${p.id}`} · Listo para usar sin conexión ·{" "}
              {formatSyncedAt(props.offlineReady.syncedAt)}
            </p>
          ) : !waiting && props.offlineReady?.dataComplete ? (
            <p className="muted" style={{ margin: "8px 0 0", fontSize: "0.78rem" }}>
              Datos guardados · falta preparar navegación de esta versión
            </p>
          ) : null}
        </div>
        <div className="plan-card-footer plan-card-footer-stack">
          <AppLink
            href={`/despachos/${p.id}`}
            className={`btn ${hasPendingOps ? "btn-primary" : "btn-secondary"}`}
          >
            {cta}
          </AppLink>
          {!waiting && !props.offlineReady?.complete && props.onPrepareOffline ? (
            <button
              type="button"
              className="btn btn-ghost"
              disabled={props.preparing}
              onClick={() => props.onPrepareOffline?.(p)}
            >
              {props.preparing ? "Preparando…" : "Preparar sin conexión"}
            </button>
          ) : null}
        </div>
      </article>
    )
  }

  return (
    <article className={`card plan-card-flow${props.hero ? " despacho-hero" : ""}`}>
      <div className="plan-card-body">
        <div className="despacho-hero-head">
          <div className="driver-plan-title">
            <span className="driver-eyebrow">{p.planning_code || `Plan #${p.id}`}</span>
            <h2>{p.route_name || "Despacho asignado"}</h2>
          </div>
          <span className={`pill${p.status === "picking_generated" ? " pill-ok" : ""}`}>
            {statusLabel(p.status)}
          </span>
        </div>
        <p className={styles.quick}>
          <strong>{p.truck_name || "Vehículo por confirmar"}</strong>{p.truck_plate ? " · " + p.truck_plate : ""} · {formatDate(p.planning_date)}
          <br />{clients ?? "—"} clientes · {docs ?? "—"} documentos
        </p>
        {props.progress ? (
          <RouteProgressCard progress={props.progress} variant="compact" />
        ) : null}

        {waiting ? <p className={styles.notes} style={{ paddingLeft: 12 }}>
          <strong>Picking pendiente.</strong> Puedes consultar los clientes. Confirma la carga con bodega antes de registrar entregas.
        </p> : <div className="despacho-amount">
          <span className="despacho-amount-label">{loadLabel}</span>
          <div className="despacho-amount-value">
            {amount != null ? moneyCLP(amount) : "Monto no disponible"}
          </div>
        </div>}

        {!waiting && props.offlineReady?.complete ? (
          <p className="muted" style={{ margin: "10px 0 0", fontSize: "0.78rem" }}>
            {p.planning_code || `Plan #${p.id}`} · Listo sin conexión ·{" "}
            {formatSyncedAt(props.offlineReady.syncedAt)}
          </p>
        ) : !waiting && props.offlineReady?.dataComplete ? (
          <p className="muted" style={{ margin: "10px 0 0", fontSize: "0.78rem" }}>
            Datos guardados · falta preparar navegación de esta versión
          </p>
        ) : null}
      </div>

      <div className="plan-card-footer plan-card-footer-stack">
        <AppLink
          href={`/despachos/${p.id}`}
          className={`btn ${props.hero ? "btn-primary btn-with-arrow" : "btn-secondary"}`}
        >
          {cta}
          {props.hero ? (
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden>
              <path d="M5 12h14" />
              <path d="m13 6 6 6-6 6" />
            </svg>
          ) : null}
        </AppLink>
        {!waiting && !props.offlineReady?.complete && props.onPrepareOffline ? (
          <button
            type="button"
            className="btn btn-ghost"
            disabled={props.preparing}
            onClick={() => props.onPrepareOffline?.(p)}
          >
            {props.preparing ? "Preparando…" : "Preparar sin conexión"}
          </button>
        ) : null}
      </div>
    </article>
  )
}

export default function DespachosPage() {
  const [items, setItems] = useState<DriverDespacho[] | null>(null)
  const [progressById, setProgressById] = useState<Record<number, RouteProgress>>({})
  const [error, setError] = useState<string | null>(null)
  const [syncNote, setSyncNote] = useState<string | null>(null)
  const [readyById, setReadyById] = useState<Record<number, OfflinePlanReady>>({})
  const [preparingId, setPreparingId] = useState<number | null>(null)
  const todayLabel = useMemo(() => {
    const ymd = santiagoTodayYmd()
    const [y, m, d] = ymd.split("-")
    return `${d}/${m}/${y}`
  }, [])

  async function preparePlanOffline(plan: DriverDespacho) {
    const uid = getSessionUserId()
    if (!uid) return
    setActivePlanId(uid, plan.id)
    setPreparingId(plan.id)
    setSyncNote(`Preparando ${plan.planning_code || `plan #${plan.id}`}…`)
    try {
      const ready = await offlineSyncRuntime.syncPlan(plan.id, {
        force: true,
        manual: true,
        plan,
      })
      if (ready) {
        setReadyById((prev) => ({ ...prev, [ready.planId]: ready }))
        setSyncNote(
          ready.complete
            ? `${plan.planning_code || `Plan #${plan.id}`} listo sin conexión`
            : "Preparación incompleta · reintenta con señal",
        )
      }
      else setSyncNote("No se pudo preparar el recorrido. Comprueba la señal y el picking.")
    } catch {
      setSyncNote("No se pudo guardar la ruta. Reintenta con conexión.")
    } finally {
      setPreparingId(null)
    }
  }

  useEffect(() => {
    let cancelled = false

    async function applyOfflineSnapshot() {
      const outcome = await readOfflineDespachos()
      if (cancelled) return
      if (outcome.status === "success") {
        setItems(outcome.items as DriverDespacho[])
        setError(null)
        const build = await loadOfflineBuildInfo()
        const ready = await listOfflineReadyPlans(getSessionUserId() || "", {
          includeDataOnly: true,
        })
        if (!cancelled) {
          const map: Record<number, OfflinePlanReady> = {}
          for (const r of ready) {
            map[r.planId] = {
              ...r,
              complete: isOfflineUiReady(r, build.navBuildId),
            }
          }
          setReadyById(map)
        }
        return
      }
      setItems([])
      setError(
        outcome.status === "empty"
          ? outcome.message
          : outcome.message ||
              "No tienes despachos descargados. Conéctate a internet para sincronizarlos.",
      )
    }

    async function load() {
      // Causa raíz iPhone: fetch API cuelga offline → nunca caía al catch de IDB.
      if (isDeviceOffline()) {
        await applyOfflineSnapshot()
        return
      }

      try {
        const data = await listMyDespachos()
        if (cancelled) return
        const list = data.items || []
        setItems(list)
        setError(null)
        const uid = getSessionUserId() || String(data.driver_user_id || "")
        if (uid) {
          const syncedAt = new Date().toISOString()
          await saveOfflinePlans(uid, {
            items: list,
            count: list.length,
            syncedAt,
          })
          await saveOfflineMeta({
            userId: uid,
            email: "",
            profiles: ["chofer"],
            syncedAt,
          })
        }
        const activePlanId = uid ? getActivePlanId(uid) : null
        const probePlans = selectProgressProbeCandidates(list, { activePlanId })
        const map: Record<number, RouteProgress> = {}
        await Promise.all(
          probePlans.map(async (p) => {
            try {
              const res = await getMyDespachoProgress(p.id)
              if (res.progress) map[p.id] = res.progress
            } catch {
              /* ignore */
            }
          }),
        )
        if (!cancelled) setProgressById(map)

        if (uid && !cancelled) {
          offlineSyncRuntime.setUserId(uid)
          offlineSyncRuntime.markApiReachable(true)
          offlineSyncRuntime.rememberPlans(list)
          const build = await loadOfflineBuildInfo()
          const existing = await listOfflineReadyPlans(uid, { includeDataOnly: true })
          if (!cancelled) {
            const readyMap: Record<number, OfflinePlanReady> = {}
            for (const r of existing) {
              readyMap[r.planId] = {
                ...r,
                complete: isOfflineUiReady(r, build.navBuildId),
              }
            }
            setReadyById(readyMap)
          }
          setSyncNote("Preparando recorrido prioritario…")
          void offlineSyncRuntime
            .runPriorityCycle(list)
            .then(async () => {
              if (cancelled) return
              const st = offlineSyncRuntime.getState()
              setSyncNote(st.message || null)
              const refreshed = await listOfflineReadyPlans(uid, {
                includeDataOnly: true,
              })
              const readyMap: Record<number, OfflinePlanReady> = {}
              for (const r of refreshed) {
                readyMap[r.planId] = {
                  ...r,
                  complete: isOfflineUiReady(r, build.navBuildId),
                }
              }
              setReadyById(readyMap)
            })
            .catch(() => {
              if (!cancelled) setSyncNote("No se pudo guardar la ruta sin conexión")
            })
        }
      } catch (err) {
        if (cancelled) return
        if (isLikelyOfflineError(err) || isDeviceOffline()) {
          await applyOfflineSnapshot()
          return
        }
        setError(err instanceof ApiError ? err.message : "No se pudieron cargar los despachos")
        setItems([])
      }
    }
    void load()
    return () => {
      cancelled = true
    }
  }, [])

  const buckets = useMemo(
    () => partitionPlansByDate(items || []),
    [items],
  )

  const pendingPast = useMemo(() => {
    return [...buckets.history, ...buckets.unknown].filter((p) => {
      const pr = progressById[p.id]
      if (!pr) return true
      return pr.remaining_clients > 0 || (pr.by_result?.in_progress || 0) > 0
    })
  }, [buckets.history, buckets.unknown, progressById])

  const closedHistory = useMemo(() => {
    return [...buckets.history, ...buckets.unknown].filter((p) => {
      const pr = progressById[p.id]
      if (!pr) return false
      return pr.remaining_clients <= 0 && (pr.by_result?.in_progress || 0) <= 0
    })
  }, [buckets.history, buckets.unknown, progressById])

  if (items === null && !error) {
    return <div className="empty">Cargando despachos…</div>
  }

  if (error) {
    return (
      <div className="stack-gap">
        <div className="banner banner-error" role="alert">
          {error}
        </div>
        <button
          type="button"
          className="btn btn-secondary"
          onClick={() => window.location.reload()}
        >
          Reintentar
        </button>
      </div>
    )
  }

  if (!items || items.length === 0) {
    return (
      <div className="card empty">
        <h2 style={{ marginBottom: 8 }}>Sin despachos asignados</h2>
        <p className="muted">
          No hay planificaciones con tu usuario como chofer. Si crees que falta
          uno, pide a operaciones que te asigne con el selector de chofer.
        </p>
        <AppLink className="btn btn-secondary" href="/mi-productividad">Mi avance</AppLink>
      </div>
    )
  }

  const otherUpcoming = buckets.today.length ? buckets.upcoming : buckets.upcoming.slice(1)
  const todayProgress = buckets.today.map(p => progressById[p.id])
  const hasTodayProgress = todayProgress.length > 0 && todayProgress.every(Boolean)
  const todayManaged = hasTodayProgress
    ? todayProgress.reduce((sum, p) => sum + (p?.managed_clients ?? 0), 0)
    : null
  const todayRemaining = hasTodayProgress
    ? todayProgress.reduce((sum, p) => sum + (p?.remaining_clients ?? 0), 0)
    : null

  return (
    <div className="stack-gap driver-home">
      {buckets.today.length <= 1 ? <div className={styles.inline}>
        <h1 className={styles.title}>Mis despachos</h1>
        <AppLink className="btn btn-secondary btn-compact" href="/mi-productividad">Mi avance</AppLink>
      </div> : <section className="driver-jornada" aria-label="Resumen de jornada">
        <div className="driver-eyebrow">Jornada · {todayLabel}</div>
        <div className="driver-jornada-head">
          <h2>Mis despachos</h2>
          <AppLink className="btn btn-secondary btn-compact" href="/mi-productividad">Mi avance</AppLink>
        </div>
        <div className="driver-jornada-grid">
          <div><strong>{buckets.today.length}</strong><span>Despachos hoy</span></div>
          <div><strong>{todayManaged ?? "—"}</strong><span>Gestionados</span></div>
          <div><strong>{todayRemaining ?? "—"}</strong><span>Por gestionar</span></div>
        </div>
        {!hasTodayProgress && buckets.today.length > 0 ? (
          <p className="driver-small-note">Avance pendiente de consultar.</p>
        ) : null}
      </section>}
      {syncNote ? (
        <p className="muted" role="status" style={{ margin: 0, fontSize: "0.78rem" }}>
          {syncNote}
        </p>
      ) : null}
      <section>
        <h2 className="section-title">
          {buckets.today.length ? "Hoy" : buckets.upcoming.length ? "Tu próximo despacho" : "Hoy"}
        </h2>
        {buckets.today.length === 0 && buckets.upcoming.length > 0 ? (
          <PlanCard key={buckets.upcoming[0].id} plan={buckets.upcoming[0]} hero
            cta="Abrir despacho" onPrepareOffline={preparePlanOffline}
            preparing={preparingId === buckets.upcoming[0].id}
            offlineReady={readyById[buckets.upcoming[0].id] || null} />
        ) : buckets.today.length === 0 ? (
          <div className="card">
            <p style={{ margin: 0 }}>No tienes un despacho asignado para hoy.</p>
            <p className="muted" style={{ margin: "8px 0 0", fontSize: "0.85rem" }}>
              {pendingPast.length > 0
                ? `Hay ${pendingPast.length} despacho(s) de días anteriores con gestiones pendientes.`
                : "Consulta próximos o historial más abajo."}
            </p>
          </div>
        ) : (
          <div className="stack-gap">
            {buckets.today.map((p) => (
              <PlanCard
                key={p.id}
                plan={p}
                hero
                cta="Abrir despacho"
                progress={progressById[p.id] || null}
                offlineReady={readyById[p.id] || null}
                onPrepareOffline={preparePlanOffline}
                preparing={preparingId === p.id}
              />
            ))}
          </div>
        )}
      </section>

      {pendingPast.length > 0 ? (
        <section>
          <h2 className="section-title">Despachos pendientes</h2>
          <p className="muted" style={{ margin: "0 0 10px", fontSize: "0.78rem" }}>
            Planes de días anteriores con clientes aún por gestionar. La fecha del
            picking no se altera.
          </p>
          <div className="stack-gap">
            {pendingPast.map((p) => (
              <PlanCard
                key={p.id}
                plan={p}
                compact
                progress={progressById[p.id] || null}
                offlineReady={readyById[p.id] || null}
                onPrepareOffline={preparePlanOffline}
                preparing={preparingId === p.id}
              />
            ))}
          </div>
        </section>
      ) : null}

      {otherUpcoming.length > 0 && <details className="details-block">
        <summary>
          Próximos despachos
          <span className="muted">{otherUpcoming.length}</span>
        </summary>
        <div className="details-body">
          {otherUpcoming.map((p) => (
              <PlanCard key={p.id} plan={p} compact cta="Ver detalle" />
            ))}
        </div>
      </details>}

      <details className="details-block">
        <summary>
          Historial
          <span className="muted">{closedHistory.length}</span>
        </summary>
        <div className="details-body">
          {closedHistory.length === 0 ? (
            <p className="muted" style={{ margin: 0 }}>
              Sin historial gestionado aún.
            </p>
          ) : (
            closedHistory.map((p) => (
              <PlanCard
                key={p.id}
                plan={p}
                compact
                cta="Ver detalle"
                progress={progressById[p.id] || null}
              />
            ))
          )}
        </div>
      </details>
    </div>
  )
}
