"use client"

import { useEffect, useRef, useState } from "react"
import { ArrowDown, ArrowUp, ArrowUpToLine, RefreshCw } from "lucide-react"
import { Button } from "@/components/ui/button"
import {
  getDeliveryMapByPlan, publishDriverOrder, type DeliveryMapPayload, type DeliveryMapStop,
} from "@/lib/delivery-map-api"

const label = (s: DeliveryMapStop) => s.fantasy_name?.trim() || s.customer_name || "Sin nombre"

export function DriverStopOrder({ planId, refreshToken }: { planId: number; refreshToken: number }) {
  const [data, setData] = useState<DeliveryMapPayload | null>(null)
  const [draft, setDraft] = useState<DeliveryMapStop[]>([])
  const [notice, setNotice] = useState("")
  const [error, setError] = useState("")
  const [reload, setReload] = useState(0)
  const [saving, setSaving] = useState(false)
  const publishing = useRef(false)
  const sequence = data?.driver_sequence
  const editable = ["planned", "invoicing", "ready_for_picking", "picking_generated"].includes(data?.load.status ?? "")
  const changed = draft.some((s, i) => data?.stops[i]?.customer_key !== s.customer_key)

  useEffect(() => {
    let current = true
    setData(null)
    setDraft([])
    setError("")
    setNotice("")
    getDeliveryMapByPlan(planId).then(result => {
      if (!current) return
      if (result.load.plan_id !== planId || !result.driver_sequence) {
        throw new Error("La API aún no tiene disponible el orden del chofer.")
      }
      setData(result)
      setDraft(result.stops)
    }).catch(() => {
      if (current) setError("No se pudo cargar el orden del chofer. Comprueba que la API esté actualizada.")
    })
    return () => { current = false }
  }, [planId, refreshToken, reload])

  function move(from: number, to: number) {
    if (publishing.current || !editable || to < 0 || to >= draft.length) return
    const next = draft.slice()
    next.splice(to, 0, ...next.splice(from, 1))
    setDraft(next)
    setNotice(`${label(next[to])} quedó en la posición ${to + 1}. Falta guardar.`)
    setError("")
  }

  async function publish() {
    if (publishing.current || !data || !sequence || !editable || !changed || !draft.length) return
    if (!window.confirm(`¿Publicar ${draft.length} paradas para el chofer? Comenzará por ${label(draft[0])}.`)) return
    publishing.current = true
    setSaving(true)
    setError("")
    setNotice("")
    try {
      const res = await publishDriverOrder(planId, sequence.revision, draft.map(s => s.customer_key))
      if (res.customers !== draft.length || !(res.revision > sequence.revision)) throw new Error("Recarga para verificar el orden.")
      setData({ ...data, stops: draft, driver_sequence: { revision: res.revision, manual: true, stale: false } })
      setNotice("Orden guardado. Pídele al chofer que actualice su despacho con señal antes de salir.")
    } catch (e) {
      setError(e instanceof Error ? e.message : "No pudimos confirmar el cambio. Recarga para verificar.")
    } finally {
      setSaving(false)
      publishing.current = false
    }
  }

  return (
    <section className="space-y-3 rounded-lg border bg-card p-4" aria-label="Orden del chofer">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="font-semibold">Orden para el chofer {data && `· ${draft.length} paradas`}</h3>
        <Button size="sm" variant="outline" disabled={saving} onClick={() => {
          if (!changed || window.confirm("¿Descartar los cambios sin guardar y volver a cargar?")) setReload(v => v + 1)
        }}><RefreshCw aria-hidden /> Recargar</Button>
      </div>
      {data ? <>
        <p className="text-sm text-muted-foreground">
          {editable ? "Elige dónde empezar y ajusta las paradas antes de la primera visita. Los documentos de cada cliente quedan juntos."
            : "El despacho ya salió o está cerrado. Puedes consultar el orden publicado."}
          {" "}Este orden se usa en la app del chofer. El picking, los kilómetros y los costos siguen según el plan original.
        </p>
        {sequence?.stale && <p className="text-sm text-amber-600 dark:text-amber-300">Cambió la lista de clientes. Se muestra el orden original con las paradas vigentes.</p>}
        <ol className="divide-y rounded-lg border">
          {draft.map((s, i) => (
            <li key={s.customer_key} className="flex flex-wrap items-center gap-2 p-2.5">
              <span className="flex size-8 shrink-0 items-center justify-center rounded-full bg-muted text-sm font-semibold">{i+1}</span>
              <div className="min-w-0 flex-1 basis-40 break-words">
                <strong className="text-sm">{label(s)}</strong>
                <p className="text-xs text-muted-foreground">{[s.address, s.city].filter(Boolean).join(" · ") || "Sin dirección"}</p>
                {(!s.has_coordinates || s.multiple_addresses) && (
                  <p className="text-xs text-amber-700 dark:text-amber-300">{[!s.has_coordinates && "Sin GPS", s.multiple_addresses && "Revisar direcciones"].filter(Boolean).join(" · ")}</p>
                )}
              </div>
              {editable && <div className="ml-auto flex gap-1">
                <Button variant="outline" size="sm" aria-label={`Poner primero a ${label(s)}`} disabled={saving || i === 0} onClick={() => move(i, 0)}>
                  <ArrowUpToLine aria-hidden /> Primero
                </Button>
                <Button size="icon" variant="outline" aria-label={`Subir ${label(s)}`} disabled={saving || i === 0} onClick={() => move(i, i-1)}><ArrowUp /></Button>
                <Button size="icon" variant="outline" aria-label={`Bajar ${label(s)}`} disabled={saving || i === draft.length-1} onClick={() => move(i, i+1)}><ArrowDown /></Button>
              </div>}
            </li>
          ))}
        </ol>
        {editable && <div className="flex flex-wrap items-center gap-2">
          <Button onClick={publish} disabled={!changed || saving}>{saving ? "Guardando…" : "Guardar orden para el chofer"}</Button>
          {changed && <Button variant="ghost" disabled={saving} onClick={() => {
            setDraft(data.stops)
            setNotice("")
            setError("")
          }}>Deshacer cambios</Button>}
        </div>}
      </> : !error && <p role="status">Cargando paradas…</p>}
      {notice && <p className="text-sm" role="status">{notice}</p>}
      {error && <p className="text-sm text-destructive" role="alert">{error}</p>}
    </section>
  )
}
