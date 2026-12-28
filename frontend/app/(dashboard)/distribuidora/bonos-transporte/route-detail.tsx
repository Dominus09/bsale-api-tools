import { useState } from "react"
import Link from "next/link"
import { ExternalLink, Plus, UsersRound } from "lucide-react"

import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { cn } from "@/lib/utils"
import { amount, normalize, stopLabels, verdicts } from "./display"
import { ReasonForm, selectClass, VerdictLabel } from "./controls"
import { boxInput, crewGaps, excluded, validSelection, type Member, type Report, type Route, type Save, type Verdict } from "./report"

type Props = {
  route: Route
  report: Report
  save: Save
  openCrew?: boolean
  busy: boolean
}

function CrewEditor({ route, report, busy, save }: Props) {
  const current = route.crew.filter(p => p.role === "peoneta")
  const count = route.assistant_count
  const [selected, setSelected] = useState(() =>
    Array.from({ length: count ?? 0 }, (_, i) => current[i]?.key ?? ""),
  )
  const [name, setName] = useState("")
  const trimmed = name.trim().replace(/\s+/g, " ")
  const duplicate = report.workers.some(p => normalize(p.name) === normalize(trimmed))
  const conflict = route.flags.some(flag => flag.startsWith("Reasigna los peonetas"))
  const changed = conflict || selected.length !== current.length || current.some(p => !selected.includes(p.key))
  const canSubmit = validSelection(route, selected) && changed && selected.every(key => report.workers.some(w => w.key === key))
  const driver = route.crew.find(p => p.role === "chofer")
  return (
    <section className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border bg-secondary/50 p-3">
        <div>
          <p className="text-xs text-muted-foreground">Chofer del despacho</p>
          <p className="font-semibold">{driver?.name || route.driver_name || "Sin asignar"}</p>
        </div>
        <Button variant="outline" size="sm" asChild>
          <Link href={`/distribuidora/planificaciones/${route.plan_id}?tab=chofer`}>
            Editar chofer o cantidad
          </Link>
        </Button>
      </div>
      <div>
        <h3 className="flex items-center gap-2 font-semibold"><UsersRound className="size-4" />Peonetas</h3>
        <p className="mt-1 text-muted-foreground">
          {count == null ? "Registra la cantidad en la ficha del despacho, incluso si es cero."
            : count === 0 ? "El plan indica que el chofer sale solo."
            : "Elige a cada participante según la cantidad guardada en el despacho."}
        </p>
        {current.length > 0 && <p className="mt-2 break-words">Asignación actual · {current.map(p => p.name).join(", ")}</p>}
      </div>
      {!report.closed && count != null && (count > 0 || current.length > 0 || conflict) && (
        <ReasonForm label="Guardar tripulación" busy={busy} disabled={!canSubmit}
          submit={reason => save({ action: "crew", keys: selected, reason, plan_id: route.plan_id })}>
          {count === 0 && <p className="text-destructive">Guardar quitará la asignación de peonetas anterior.</p>}
          {selected.map((key, i) => (
            <label className="block" key={i}>Peoneta {i + 1}
              <select className={selectClass} value={key} required disabled={busy}
                onChange={e => setSelected(selected.map((prev, j) => i === j ? e.target.value : prev))}>
                <option value="">Selecciona una persona</option>
                {key && !report.workers.some(p => p.key === key) &&
                  <option value={key} disabled>{current[i]?.name} · Inactivo</option>}
                {report.workers.filter(p => p.key !== driver?.key).map(p => (
                  <option key={p.key} value={p.key} disabled={key !== p.key && selected.includes(p.key)}>
                    {p.name} · {p.key.startsWith("u:") ? "Cuenta" : "Ficha"} {p.key.slice(2)}
                  </option>
                ))}
              </select>
            </label>
          ))}
        </ReasonForm>
      )}
      {!report.closed && count != null && count > 0 && (
        <details className="rounded-lg border p-3">
          <summary className="cursor-pointer font-medium">Agregar peoneta sin cuenta</summary>
          <p className="mt-2 text-muted-foreground">
            Busca primero su nombre en la lista para mantener un solo registro. Esta opción no crea acceso a la PWA.
          </p>
          <form className="mt-3 space-y-2" onSubmit={e => {
            e.preventDefault()
            if (!busy && !duplicate && trimmed.length >= 3) {
              void save({ action: "workers", name: trimmed }).then(done => { if (done) setName("") })
            }
          }}>
            <Input value={name} onChange={e => setName(e.target.value)} required minLength={3} maxLength={80}
              disabled={busy} aria-label="Nombre completo del peoneta" placeholder="Nombre y apellido" />
            {duplicate && <p>Ya existe una persona con este nombre. Selecciónala en la lista.</p>}
            <Button variant="outline" type="submit" disabled={busy || duplicate || trimmed.length < 3}>
              <Plus />Agregar a la lista
            </Button>
          </form>
        </details>
      )}
    </section>
  )
}

function VolumeEditor({ route, save, busy, report }: Props) {
  const [restore, setRestore] = useState(false)
  const [text, setText] = useState(String(route.boxes_override ?? ""))
  const boxes = boxInput(text)
  return (
    <div className="space-y-3 rounded-lg border p-3">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h3 className="font-semibold">Cajas entregadas en la ruta</h3>
        <p className="text-lg font-semibold tabular-nums">{amount(route.boxes)}</p>
      </div>
      {route.boxes_pending && <p>Hay cantidades o conversiones pendientes. Verifica las unidades por producto antes de confirmar el total.</p>}
      {route.box_reason && <p className="break-words text-muted-foreground">Ajuste registrado · {route.box_reason}</p>}
      {!report.closed && (route.boxes_pending || route.boxes_override != null) && (
        <ReasonForm busy={busy} disabled={!restore && boxes == null}
          label={restore ? "Restaurar cálculo" : "Confirmar volumen"}
          submit={reason => save({ action: "boxes", reason, boxes: restore ? null : boxes, plan_id: route.plan_id })}>
          {route.boxes_override != null &&
            <label className="flex items-center gap-2">
              <input type="checkbox" checked={restore} onChange={e => setRestore(e.target.checked)} disabled={busy} />
              Quitar ajuste y recuperar el cálculo original
            </label>}
          {!restore && <label className="block">
            Total real de la ruta, incluido lo ya registrado
            <Input value={text} onChange={e => setText(e.target.value)} inputMode="decimal" disabled={busy}
              placeholder="0 a 100.000, máximo 4 decimales" className="mt-1" required />
            {text && boxes == null && <span className="text-destructive">Ingresa entre 0 y 100000, sin puntos de miles y con hasta 4 decimales.</span>}
          </label>}
        </ReasonForm>
      )}
    </div>
  )
}

function Deliveries(props: Props) {
  const { route } = props
  return (
    <section className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="font-semibold">{amount(route.clients)} clientes</h3>
        <Button variant="outline" size="sm" asChild>
          <Link target="_blank" rel="noopener noreferrer" href={`/distribuidora/seguimiento-entregas/planes/${route.plan_id}`}>
            Ver respaldo por producto <ExternalLink />
          </Link>
        </Button>
      </div>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        {[["Completas", route.delivered], ["Parciales", route.partial], ["Sin entrega", route.failed], ["Sin registro", route.missing]].map(([label, value]) => (
          <div key={label} className="rounded-md bg-muted p-2">
            <span className="block text-xs text-muted-foreground">{label}</span><b>{value}</b>
          </div>
        ))}
      </div>
      <VolumeEditor {...props} />
      {route.stops.length > 0 && (
        <ul className="divide-y">
          {route.stops.map((s, i) => (
            <li key={i} className="flex items-start justify-between gap-3 py-2">
              <div className="min-w-0 break-words">
                <p className="font-medium">{s.client}</p>
                <span className="text-muted-foreground">{stopLabels[s.status] ?? s.status}{s.reason && " · " + s.reason}</span>
              </div>
              <span className="shrink-0 tabular-nums">{amount(s.boxes)} cajas</span>
            </li>
          ))}
        </ul>
      )}
    </section>
  )
}

function ReviewMember({ person, route, report, busy, save }: Props & { person: Member }) {
  const [status, setStatus] = useState(person.status)
  return (
    <details className="rounded-lg border p-3" open={person.status === "pending" || undefined}>
      <summary className="cursor-pointer">
        <span className="mr-2 font-semibold">{person.name}</span>
        <span className="mr-3 text-muted-foreground">{person.role}</span>
        <VerdictLabel status={person.status} />
      </summary>
      {person.reason && <p className="mt-2 break-words text-muted-foreground">{person.reason}</p>}
      {!report.closed && <div className="mt-4">
        <ReasonForm label="Guardar evaluación" busy={busy}
          submit={reason => save({ action: "review", plan_id: route.plan_id, key: person.key, status, reason })}>
          <label className="block">Resultado de {person.name}
            <select className={selectClass} value={status} disabled={busy}
              onChange={e => setStatus(e.target.value as Verdict)}>
              {Object.entries(verdicts).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
            </select>
          </label>
          {status === "failed" && <p className="text-destructive">Confirma que el incumplimiento está acreditado y corresponde a esta persona.</p>}
          {status === "excluded" && <p>La ruta se excluirá del cálculo de esta persona.</p>}
        </ReasonForm>
      </div>}
    </details>
  )
}

type Section = "crew" | "deliveries" | "review"

export function RouteDetail(props: Props) {
  const { route } = props
  const gaps = crewGaps(route)
  const [tab, setTab] = useState<Section>(props.openCrew || gaps.length ? "crew" : "deliveries")
  const notes = Array.from(new Set([...gaps, ...route.flags]))
  return (
    <div className="min-w-0 space-y-4 text-sm">
      {excluded(route) && <VerdictLabel status="excluded" />}
      {notes.length > 0 && (
        <ul className="list-disc space-y-1 rounded-lg bg-amber-500/10 p-3 pl-7 text-amber-900 dark:text-amber-200">
          {notes.map(note => <li key={note}>{note}</li>)}
        </ul>
      )}
      <div className="flex rounded-lg bg-muted p-1" role="group" aria-label="Información de la ruta">
        {([["crew", "Equipo"], ["deliveries", "Entregas"], ["review", "Evaluar"]] as const).map(([section, label]) => (
          <button key={section} type="button" aria-pressed={tab === section} disabled={props.busy}
            className={cn("flex-1 rounded-md py-2 font-medium", tab === section ? "bg-card shadow-sm" : "text-muted-foreground")}
            onClick={() => setTab(section)}>
            {label}
          </button>
        ))}
      </div>
      <div className="flex flex-wrap gap-4 text-xs font-medium text-primary">
        <Link href={`/distribuidora/planificaciones/${route.plan_id}?tab=picking`} className="underline">Ver picking</Link>
        <Link href={`/distribuidora/planificaciones/${route.plan_id}?tab=ruta`} className="underline">Ver ruta planificada</Link>
      </div>
      {tab === "crew" && <CrewEditor {...props} key={route.crew.map(p => p.key).join(",")} />}
      {tab === "deliveries" && <Deliveries {...props} key={route.boxes_override ?? "auto"} />}
      {tab === "review" && (
        <section className="space-y-3">
          <p className="text-muted-foreground">
            {route.crew.length ? "Decide por persona. Si faltan respaldos o sincronizar visitas, deja la evaluación en revisión."
              : "Asigna primero a los participantes de la ruta."}
          </p>
          {route.crew.map(person => <ReviewMember key={person.key + person.status} person={person} {...props} />)}
        </section>
      )}
    </div>
  )
}
