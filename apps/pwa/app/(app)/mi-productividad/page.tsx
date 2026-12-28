"use client"

import { useEffect, useState } from "react"
import { AppLink } from "@/components/app-link"
import { apiFetch } from "@/lib/api"
import { getSessionUserId } from "@/lib/auth"
import styles from "./page.module.css"

type Tier = { min: number; amount: number }
type Route = {
  code: string; date: string; truck: string; role: string; status: keyof typeof labels; reviewed: boolean
  boxes: number | null; boxes_pending: boolean; clients: number; delivered: number; failed: number
  partial: number; missing: number
}
type Progress = {
  month: string; closed: boolean; policy: { version: string; routes: Tier[]; boxes: Tier[] } | null
  person: {
    met: number; evaluable: number; excluded: number; pending: number
    percent: number | null; boxes: number; boxes_pending: boolean
    total: number | null; route_bonus: number | null; box_bonus: number | null
  } | null
  routes: Route[]
}

const labels = { met: "Cumplida", pending: "En revisión", failed: "Incumplida", excluded: "No evaluable" }
const money = (value: number | null) => value == null ? "Por revisar" : "$" + value.toLocaleString("es-CL")
const qty = (value: number) => value.toLocaleString("es-CL", { maximumFractionDigits: 2, roundingMode: "trunc" })
const maximum = (tiers: Tier[]) => tiers[tiers.length - 1]

function localMonth() {
  const parts = new Intl.DateTimeFormat("es-CL", {
    timeZone: "America/Santiago", month: "2-digit", year: "numeric",
  }).formatToParts(new Date())
  return ["year", "month"].map(k => parts.find(p => p.type === k)?.value.padStart(2, "0")).join("-")
}

export default function MyProgress() {
  const [month, setMonth] = useState("")
  const [data, setData] = useState<Progress | null>(null)
  const [issue, setIssue] = useState("")
  const [refresh, setRefresh] = useState(0)
  const [all, setAll] = useState(false)
  useEffect(() => { setMonth(localMonth()) }, [])
  useEffect(() => {
    if (!month) return
    const controller = new AbortController()
    const uid = getSessionUserId()
    setIssue("")
    setData(null)
    setAll(false)
    const reset = () => { setData(null); setRefresh(n => n + 1) }
    const session = (event: StorageEvent) => {
      if (event.key == null || event.key === "pwa_user_id" || event.key === "pwa_token") reset()
    }
    window.addEventListener("online", reset)
    window.addEventListener("storage", session)
    apiFetch<Progress>("/distribuidora/pwa/mi-productividad?month=" + encodeURIComponent(month), {
      signal: controller.signal, cache: "no-store",
    }).then(result => {
      if (!controller.signal.aborted && uid === getSessionUserId()) setData(result)
    }).catch(err => {
      if (!controller.signal.aborted) setIssue(navigator.onLine
        ? (err.status === 403 ? "No tienes acceso a esta consulta." : "No se pudo consultar el avance de este período.")
        : "Necesitas conexión para consultar tu avance. Podrás revisar los registros después de sincronizar.")
    })
    return () => {
      controller.abort()
      window.removeEventListener("online", reset)
      window.removeEventListener("storage", session)
    }
  }, [month, refresh])
  const p = data?.person, policy = data?.policy
  const attention = data?.routes.filter(r => r.status !== "met" || r.boxes_pending) || []
  const routes = all || !attention.length ? data?.routes || [] : attention
  const next = policy?.boxes.find(t => t.min > (p?.boxes || 0))
  return <main className={styles.page}>
    <AppLink className={styles.back} href="/modulos">‹ Mis módulos</AppLink>
    <header className={styles.top}>
      <h2>Mi avance</h2>
      <input aria-label="Mes de las rutas" type="month" value={month}
        onChange={e => { if (e.target.value) { setData(null); setMonth(e.target.value) } }} />
    </header>
    {issue ? <section role="alert">{issue}<button onClick={() => setRefresh(n => n + 1)}>Reintentar</button></section>
      : !data ? <p role="status">Consultando tus rutas…</p>
      : !p || !policy ? <section>Sin rutas asociadas a tu cuenta este mes.</section>
      : <>
        <section className={styles.hero}>
          <span>{data.closed ? "Simulación cerrada" : "Simulación del mes"}</span>
          <h1>{money(p.total)}</h1>
          <p>Máximo individual {money(maximum(policy.routes).amount + maximum(policy.boxes).amount)}</p>
          <div className={styles.line}><strong>Rutas</strong><strong>{money(p.route_bonus)}</strong></div>
          <p>{p.evaluable ? p.met + " de " + p.evaluable + " cumplidas · " + qty(p.percent!) + " %" : "Sin rutas evaluables"}</p>
          <progress aria-label="Cumplimiento de rutas" value={p.percent ?? 0} max="100" />
          <div className={styles.line}><strong>Cajas entregadas</strong><strong>{money(p.box_bonus)}</strong></div>
          <p>{qty(p.boxes)} cajas {p.boxes_pending ? "· Falta conciliar" : next ? "· Próximo tramo en " + qty(next.min) : "· Tramo máximo"}</p>
          <progress aria-label="Cajas respecto de la meta máxima" value={p.boxes} max={Math.max(1, maximum(policy.boxes).min)} />
          <details><summary>Ver tramos del mes</summary>
            {(["routes","boxes"] as const).map(k => <div key={k}>
              <strong>{k === "routes" ? "Cumplimiento de rutas" : "Volumen entregado"}</strong>
              {policy[k].map(t => <div className={styles.line} key={t.min}>
                <span>Desde {qty(t.min)} {k === "routes" ? "%" : "cajas"}</span><span>{money(t.amount)}</span>
              </div>)}
            </div>)}
          </details>
        </section>
        <p className={styles.note}>Estimación sin efecto en tu pago. Solo considera lo registrado en el ERP.
          Las rutas sin sincronizar o en revisión no se cuentan como incumplidas.</p>
        <div className={styles.top}><h3>{attention.length && !all ? "Para revisar" : "Mis rutas"}</h3>
          {attention.length > 0 && <button onClick={() => setAll(!all)}>{all ? "Por revisar" : "Ver todas"} ({all ? attention.length : data.routes.length})</button>}</div>
        {routes.map((r, index) => <section key={r.code + "-" + index}>
          <div className={styles.line}><strong>{r.code}</strong><span className={styles[r.status]}>{labels[r.status]}</span></div>
          <p>{r.date.split("-").reverse().join("/")} · {r.truck} · {r.role}</p>
          <p>{r.delivered}/{r.clients} completas · {r.partial} parciales · {r.failed} sin entrega</p>
          {r.missing > 0 && <p className={styles.pending}>{r.missing} sin cierre registrado</p>}
          {r.boxes != null && <p>{qty(r.boxes)} cajas {r.boxes_pending && "· Por conciliar"}</p>}
          {r.reviewed && <p>Con revisión de gerencia</p>}
        </section>)}
        <p className={styles.note}>Si falta un viaje o ves una diferencia, indica el código del despacho y la fecha a tu supervisor para revisar la evidencia.</p>
        <button onClick={() => setRefresh(n => n+1)}>Actualizar avance</button>
      </>}
  </main>
}
