import { useEffect, useRef, useState } from "react"
import { useSearchParams } from "next/navigation"
import { Download, LockKeyhole, LockKeyholeOpen, RefreshCw, Warehouse } from "lucide-react"

import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "@/components/ui/dialog"
import { ReportError, requestReport, type Report, type Save } from "./report"
import { dayLabel, monthLabel, santiagoMonth, timestamp } from "./display"
import { Policy, ReasonForm } from "./controls"
import { RouteDetail } from "./route-detail"
import { Overview } from "./overview"
import { saveWorkbook } from "./workbook"

export function TransportBoard() {
  const params = useSearchParams()
  const target = params.get("month") ?? ""
  const month = /^20\d\d-(0[1-9]|1[0-2])$/.test(target) ? target : santiagoMonth()
  const plan = Number(params.get("plan")) || null
  return <Board key={month + "/" + plan} startMonth={month} plan={plan} />
}

function Board({ startMonth, plan }: { startMonth: string; plan: number | null }) {
  const [month, setMonth] = useState(startMonth)
  const [data, setData] = useState<Report | null>(null)
  const [selected, setSelected] = useState<number | null>(plan)
  const [closing, setClosing] = useState(false)
  const [acknowledged, setAcknowledged] = useState(false)
  const [error, setError] = useState("")
  const [notice, setNotice] = useState("")
  const [stale, setStale] = useState(false)
  const [busy, setBusy] = useState(false)
  const [exporting, setExporting] = useState(false)
  const [refresh, setRefresh] = useState(0)
  const saving = useRef<AbortController | null>(null)

  useEffect(() => {
    const read = new AbortController()
    const timer = setTimeout(() => read.abort(), 60000)
    let mounted = true
    setData(null)
    setError("")
    setNotice("")
    setStale(false)
    void requestReport(month, read.signal)
      .then(report => { if (mounted) setData(report) })
      .catch(err => {
        if (mounted) setError(err instanceof ReportError ? err.message : "No se pudo consultar el mes. Comprueba la conexión.")
      })
      .finally(() => clearTimeout(timer))
    return () => {
      mounted = false
      clearTimeout(timer)
      read.abort()
      saving.current?.abort()
    }
  }, [month, refresh])

  const save: Save = async update => {
    if (!data || stale || saving.current || (data.closed && update.action !== "reopen")) return false
    const mutation = new AbortController()
    saving.current = mutation
    const timer = setTimeout(() => mutation.abort(), 60000)
    setBusy(true)
    setError("")
    setNotice("")
    try {
      const result = await requestReport(month, mutation.signal, { revision: data.revision, update })
      setData(result)
      setClosing(false)
      setNotice({
        workers: "Peoneta registrado. Selecciónalo y guarda la tripulación.",
        crew: "Tripulación guardada.",
        boxes: "Volumen actualizado.",
        review: "Evaluación individual guardada.",
        close: "Simulación cerrada.",
        reopen: "Mes reabierto para revisar los datos.",
      }[update.action])
      return true
    } catch (err) {
      if (err instanceof ReportError) {
        setError(err.message)
        if ([401, 403].includes(err.status)) setData(null)
        if (err.status === 409 || err.status >= 500) setStale(true)
      } else {
        setError("La conexión se interrumpió. Actualiza para confirmar si se registró el cambio.")
        setStale(true)
      }
      return false
    } finally {
      clearTimeout(timer)
      saving.current = null
      setBusy(false)
    }
  }

  async function download() {
    if (!data || exporting || stale) return
    setExporting(true)
    setNotice("")
    setError("")
    try { await saveWorkbook(data) }
    catch { setError("No se pudo generar el Excel del mes.") }
    finally { setExporting(false) }
  }

  const route = data?.routes.find(r => r.plan_id === selected)
  const modal = Boolean(data && (closing || route))
  const future = month > santiagoMonth()
  const canClose = data && !data.problems.length && data.routes.length > 0 && !future
  const dismiss = () => {
    if (busy) return
    setSelected(null)
    setClosing(false)
    if (!stale) {
      setError("")
      setNotice("")
    }
  }
  const message = <>
    {error && <div role="alert" className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-destructive/30 bg-destructive/10 p-3 text-sm">
      {error}
      {(stale || !data) && <Button variant="outline" size="sm" onClick={() => {
        setClosing(false)
        setRefresh(n => n + 1)
      }}>Actualizar datos</Button>}
    </div>}
    {notice && <p role="status" className="rounded-lg bg-emerald-500/10 p-3 text-sm text-emerald-900 dark:text-emerald-200">{notice}</p>}
  </>

  return (
    <div className="mx-auto max-w-screen-2xl space-y-4">
      <header className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <p className="mb-1 flex items-center gap-1.5 text-xs font-medium tracking-wide text-muted-foreground">
            <Warehouse className="size-4" /> Distribuidora · Bodega Central
          </p>
          <h1 className="text-2xl font-semibold tracking-tight">Bonos de transporte</h1>
          <p className="mt-1 text-sm text-muted-foreground">Simulación mensual para choferes y peonetas, sin efecto en remuneraciones.</p>
        </div>
        <div className="flex flex-wrap gap-2">
          <Input type="month" value={month} aria-label="Mes del despacho" className="w-44 bg-card"
            onChange={e => {
              const value = e.target.value
              if (!/^20\d\d-(0[1-9]|1[0-2])$/.test(value) || value === month) return
              dismiss()
              setData(null)
              setMonth(value)
            }} />
          <Button disabled={!data && !error} variant="outline" size="icon" aria-label="Actualizar mes" onClick={() => setRefresh(n => n + 1)}>
            <RefreshCw />
          </Button>
          <Button variant="outline" disabled={!data || stale || exporting || !data.routes.length} onClick={() => void download()}>
            <Download />{exporting ? "Preparando…" : "Excel del mes"}
          </Button>
        </div>
      </header>

      <p className="rounded-lg border border-sky-500/25 bg-sky-500/5 px-4 py-3 text-sm">
        <strong>Solo incluye despachos registrados en el ERP.</strong> Los viajes hechos en Excel o PDF no se cuentan como incumplidos.
      </p>
      {!modal && message}
      {!data && !error && <p role="status">Consultando rutas y entregas de {monthLabel(month)}…</p>}
      {data && <>
        {selected && !route && <p role="alert" className="rounded-lg border bg-card p-4 text-sm">
          El despacho seleccionado no figura en {monthLabel(month)}. Verifica la fecha y el estado del plan.
        </p>}
        <Overview data={data} openPlan={id => { setSelected(id); setNotice("") }} />
        <Policy policy={data.policy} />
        <section className="flex flex-wrap items-center justify-between gap-3 rounded-xl border bg-card p-4 text-sm">
          <div className="min-w-0 flex-1 basis-64">
            <h2 className="font-semibold">{data.closed ? "Simulación cerrada" : "Cierre de " + monthLabel(month)}</h2>
            {data.closed ? <p className="text-muted-foreground">
              Resultados congelados {data.closed_at && "· " + timestamp(data.closed_at)}
            </p> : data.problems.length ? (
              <details className="mt-1">
                <summary className="cursor-pointer text-amber-800 dark:text-amber-300">Pendientes antes del cierre ({data.problems.length})</summary>
                <ul className="mt-2 list-disc space-y-1 pl-4">{data.problems.map((p, i) => <li key={i}>{p}</li>)}</ul>
              </details>
            ) : <p className="text-muted-foreground">{future ? "Los meses futuros no se pueden cerrar." : data.routes.length ? "Sin pendientes informados." : "Sin rutas que cerrar."}</p>}
          </div>
          <Button variant="outline" disabled={stale || (!data.closed && !canClose)} onClick={() => {
            setClosing(true)
            setAcknowledged(false)
            setNotice("")
          }}>
            {data.closed ? <><LockKeyholeOpen /> Reabrir simulación</> : <><LockKeyhole /> Cerrar simulación</>}
          </Button>
        </section>
      </>}

      <Dialog open={modal} onOpenChange={open => { if (!open) dismiss() }}>
        <DialogContent className="max-h-[90dvh] min-w-0 p-4 sm:max-w-2xl sm:p-6" showCloseButton={!busy}>
          <DialogHeader className="pr-6">
            <DialogTitle>{route ? route.code + " · " + dayLabel(route.date) : monthLabel(month)}</DialogTitle>
            <DialogDescription>
              {route ? [route.truck, route.driver_name, data?.closed && "Simulación cerrada"].filter(Boolean).join(" · ")
                : data?.closed ? "Reabrir permite volver a calcular el mes con los registros actuales."
                : "Se congelarán los resultados de todo el mes. Esta acción no autoriza pagos."}
            </DialogDescription>
          </DialogHeader>
          {message}
          <fieldset className="min-w-0" disabled={stale || busy}>
            {data && route && <RouteDetail openCrew={route.plan_id === plan} route={route} report={data} save={save} busy={busy} />}
            {data && closing && (
              <ReasonForm busy={busy} disabled={!data.closed && !acknowledged} label={data.closed ? "Confirmar reapertura" : "Confirmar cierre"}
                submit={reason => save({ action: data.closed ? "reopen" : "close", reason })}>
                {!data.closed && (
                  <label className="flex items-start gap-3 rounded-md border bg-muted/50 p-3 text-sm">
                    <input className="mt-1 size-4 shrink-0" type="checkbox" checked={acknowledged} required
                      onChange={e => setAcknowledged(e.target.checked)} />
                    Entiendo que este cierre es una simulación sin efecto en la liquidación.
                    Solo incluye rutas del ERP. Los viajes registrados únicamente en Excel o PDF quedan fuera.
                  </label>
                )}
              </ReasonForm>
            )}
          </fieldset>
        </DialogContent>
      </Dialog>
    </div>
  )
}
