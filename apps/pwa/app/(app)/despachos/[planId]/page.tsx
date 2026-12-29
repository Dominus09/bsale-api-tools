"use client"

import { useParams } from "next/navigation"
import { useEffect, useState } from "react"
import styles from "../departure.module.css"
import { planLoadLabel } from "@/lib/plan-buckets"
import { AppLink } from "@/components/app-link"
import { RouteProgressCard } from "@/components/route-progress-card"
import {
  ApiError,
  getMyDespacho,
  type DriverDespacho,
  type RouteProgress,
} from "@/lib/api"
import { setActivePlanId } from "@/lib/active-plan"
import { useRouteRecords } from "@/lib/use-route-records"
import { getSessionUserId } from "@/lib/auth"
import { moneyCLP } from "@/lib/delivery-flow"
import { formatDate, statusLabel } from "@/lib/format"
import { asAmount } from "@/lib/money-display"
import { isDeviceOffline, readOfflinePlanFromList } from "@/lib/offline-load"
import { isLikelyOfflineError } from "@/lib/offline-store"

export default function DespachoDetailPage() {
  const params = useParams()
  const planId = Number(params.planId)
  const { local, revision } = useRouteRecords(planId)
  const [plan, setPlan] = useState<DriverDespacho | null>(null)
  const [progress, setProgress] = useState<RouteProgress | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    setPlan(null)
    setProgress(null)
    setError(null)
    if (!Number.isFinite(planId) || planId < 1) {
      setError("Identificador de despacho inválido")
      return
    }
    const uid = getSessionUserId()
    if (uid) setActivePlanId(uid, planId)
    let cancelled = false
    async function loadFromOffline() {
      const outcome = await readOfflinePlanFromList(planId)
      if (cancelled) return
      if (outcome.status === "success") {
        setPlan(outcome.plan as DriverDespacho)
        setProgress(null)
        setError(null)
        return
      }
      setError(outcome.message)
    }
    async function load() {
      // Pintar snapshot local de inmediato; refrescar en red si hay conectividad.
      const local = await readOfflinePlanFromList(planId)
      let hasLocal = false
      if (!cancelled && local.status === "success") {
        setPlan(local.plan as DriverDespacho)
        setProgress(null)
        setError(null)
        hasLocal = true
      } else if (!cancelled && isDeviceOffline()) {
        setError(
          local.status === "error" || local.status === "empty"
            ? local.message
            : "Este despacho no está descargado.",
        )
        return
      }
      if (cancelled || isDeviceOffline()) return
      try {
        const data = await getMyDespacho(planId)
        if (cancelled) return
        setPlan(data.plan)
        setProgress(data.progress || null)
        setError(null)
      } catch (err) {
        if (cancelled) return
        if (err instanceof ApiError && [401, 403, 404].includes(err.status)) {
          setPlan(null)
          setProgress(null)
          setError("Este despacho ya no está disponible para tu cuenta.")
          return
        }
        if (hasLocal) return
        if (isLikelyOfflineError(err) || isDeviceOffline()) {
          await loadFromOffline()
          return
        }
        setError(err instanceof ApiError ? err.message : "Error al cargar")
      }
    }
    void load()
    return () => {
      cancelled = true
    }
  }, [planId, revision])

  if (error) {
    return <div className="banner banner-error">{error}</div>
  }

  if (!plan) {
    return <div className="empty">Cargando resumen…</div>
  }

  const amount = asAmount(plan.amount_total)
  const docs =
    typeof plan.document_count === "number" ? plan.document_count : null
  const clients =
    typeof plan.client_count === "number" ? plan.client_count : null
  const nextKey = progress?.next_customer?.customer_key
  const nextHref = nextKey && !local.has(nextKey)
    ? `/despachos/${planId}/clientes/${encodeURIComponent(nextKey)}`
    : null

  return (
    <div className="stack-gap">
      <div className="card despacho-hero">
        <div className="despacho-hero-head">
          <div className="driver-plan-title">
            <span className="driver-eyebrow">{plan.planning_code || `Plan #${plan.id}`}</span>
            <h2>{plan.route_name || "Despacho asignado"}</h2>
            <p className="muted" style={{ margin: "4px 0 0", fontSize: "0.8rem" }}>
              {formatDate(plan.planning_date)}
            </p>
          </div>
          <span className={`pill${plan.status === "picking_generated" ? " pill-ok" : ""}`}>
            {statusLabel(plan.status)}
          </span>
        </div>

        <p className={styles.quick}>
          <strong>{plan.truck_name || "Vehículo por confirmar"}</strong>{plan.truck_plate ? " · " + plan.truck_plate : ""}
          <br />{clients ?? "—"} clientes · {docs ?? "—"} documentos
          {amount != null && planLoadLabel(plan) !== "Picking pendiente" && " · " + moneyCLP(amount)}
        </p>
        <div className={styles.pair}>
          <AppLink href={`/despachos/${planId}/clientes`} className="btn btn-primary">
            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true"><circle cx="10" cy="10" r="7"/><path d="m15 15 6 6"/></svg>
            Ver clientes
          </AppLink>
          <AppLink href={`/despachos/${planId}/mapa`} className="btn btn-secondary">
            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true"><path d="M20 10c0 6-8 12-8 12S4 16 4 10a8 8 0 1 1 16 0Z"/><circle cx="12" cy="10" r="3"/></svg>
            Ver mapa
          </AppLink>
        </div>
        <p className={styles.tip}>Busca por local, calle, OC o folio. La lista también incluye clientes sin GPS.</p>
      </div>

      {plan.departure && (
        <section className="card" aria-label="Control de salida">
          <div className="meta-row">
            <strong>Antes de salir</strong>
            <span className="muted">{planLoadLabel(plan)}</span>
          </div>
          <p className={styles.tip}>
            {plan.driver_name || "Chofer asignado"} · {plan.departure.helpers.join(", ") ||
              (plan.departure.assistant_count === 0 ? "Sin peonetas" : "Peonetas por confirmar")}
          </p>
          {plan.departure.alerts.length > 0 && (
            <ul className={styles.notes}>
              {plan.departure.alerts.map(note => <li key={note}>{note}</li>)}
            </ul>
          )}
        </section>
      )}
      {progress ? <RouteProgressCard progress={progress} nextHref={nextHref} /> :
        <p className="driver-small-note">Avance no disponible. Consulta los clientes del despacho.</p>}
      <details className={styles.flow}>
        <summary>¿Cómo registro una entrega?</summary>
        <ol>
          <li>En <strong>Ver clientes</strong>, abre la ficha y confirma el local y la dirección.</li>
          <li>Cuando llegues, toca <strong>Comenzar entrega</strong>. Revisa cada folio y registra lo recibido.</li>
          <li>Marca cómo pagaron cada documento. Si quedó por cobrar, elige <strong>Pago pendiente</strong>.</li>
          <li>Revisa el resumen, finaliza y espera la confirmación. Si no hay señal, comprueba los envíos pendientes antes de repetir.</li>
        </ol>
      </details>
    </div>
  )
}
