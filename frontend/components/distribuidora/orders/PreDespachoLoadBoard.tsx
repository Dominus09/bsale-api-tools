"use client"

import { useState } from "react"
import { Check, MapPinOff, Scale, Truck, X } from "lucide-react"
import { Button } from "@/components/ui/button"
import type { DistribuidoraDispatchPrepPlanningRow as Order, DistribuidoraTruck } from "@/lib/api"
import {
  type buildLoadBoard, type LoadFilter, type TruckAssignments, projectLoad, summarizeLoad,
} from "@/lib/pre-despacho-carga"
import { cn } from "@/lib/utils"

const clp = new Intl.NumberFormat("es-CL", { style: "currency", currency: "CLP" })
const kg = new Intl.NumberFormat("es-CL", { maximumFractionDigits: 1 })
const caution = "text-amber-800 dark:text-amber-300"
const danger = "text-red-700 dark:text-red-300"
type Load = ReturnType<typeof summarizeLoad>

function kilos(load: Load) {
  if (!load.known) return "Peso pendiente"
  return (load.weight.incomplete ? "≥ " : "") + kg.format(load.weight.knownKg) + " kg"
}

function Capacity({ load }: { load: Load }) {
  const { weight, over, limit, utilization } = load
  const warn = weight.incomplete || limit == null
  return (
    <div className="space-y-1.5">
      <div className={cn("flex flex-wrap justify-between gap-1 text-xs font-medium tabular-nums", over ? danger : warn && caution)}>
        <span>{kilos(load)}{limit != null ? " / " + kg.format(limit) + " kg" : " · Sin capacidad registrada"}</span>
        {utilization != null ? <strong>{weight.incomplete ? "≥ " : ""}{kg.format(utilization)}%</strong> : null}
      </div>
      {utilization != null ? (
        <div className="h-1.5 overflow-hidden rounded-full bg-muted" aria-hidden>
          <div className={cn("h-full rounded-full transition-[width]", over ? "bg-red-500" :
            warn || utilization >= 90 ? "bg-amber-500" : "bg-emerald-500")}
            style={{ width: Math.min(100, utilization) + "%" }} />
        </div>
      ) : null}
      {over || weight.incomplete ? (
        <p className={cn("text-xs font-semibold", over ? danger : caution)}>
          {over ? "Supera la capacidad" : ""}
          {over && weight.incomplete ? " · " : ""}
          {weight.incomplete ? "Peso incompleto" : ""}
        </p>
      ) : null}
    </div>
  )
}

export function PreDespachoLoadBoard({ board, filter, onFilter }: {
  board: ReturnType<typeof buildLoadBoard>
  filter: LoadFilter
  onFilter: (value: LoadFilter) => void
}) {
  const { assigned, trucks, unassigned, incomplete, noGps } = board
  const filters = [
    { value: "all", label: "OC cargadas", count: assigned.count + unassigned.size },
    { value: "unassigned", label: "Sin camión", count: unassigned.size, icon: Truck },
    { value: "incomplete", label: "Peso incompleto", count: incomplete.size, icon: Scale },
    { value: "no-gps", label: "Sin GPS", count: noGps.size, icon: MapPinOff },
  ] as const
  return (
    <div className="space-y-3">
      {trucks.length > 0 ? (
        <div className="grid grid-cols-[repeat(auto-fit,minmax(min(100%,17rem),1fr))] gap-2">
          {trucks.map(load => {
            const { truck, count, clients, cities, days, amount } = load
            const active = filter === truck.id
            return (
              <button key={truck.id} type="button" aria-pressed={active}
                aria-label={"Filtrar por " + truck.name + " " + truck.plate}
                onClick={() => onFilter(active ? "all" : truck.id)}
                className={cn("min-w-0 space-y-2 rounded-xl border bg-card p-3.5 text-left transition-colors hover:border-primary focus-visible:ring-2 focus-visible:ring-ring",
                  active ? "border-primary bg-primary/5 ring-1 ring-primary" : load.over ? "border-red-500/60" : "border-lq-line")}>
                <div className="flex flex-wrap items-center justify-between gap-1.5">
                  <span className="flex min-w-0 items-center gap-2 text-sm font-semibold">
                    <Truck className="size-4 shrink-0 text-lq-muted" aria-hidden />
                    {truck.name}
                  </span>
                  <span className="rounded border bg-muted/60 px-1.5 py-0.5 font-mono text-xs font-medium">
                    {truck.plate || "#" + truck.id}
                  </span>
                </div>
                <div className="flex flex-wrap justify-between gap-1 text-xs tabular-nums">
                  <span>{count} OC · {clients ? clients + (clients === 1 ? " cliente" : " clientes") : "Sin ID de cliente"}</span>
                  <strong>{clp.format(amount)}</strong>
                </div>
                <Capacity load={load} />
                <p className="line-clamp-2 text-xs leading-5 text-lq-muted" title={cities.join(", ") + " · " + days.join(", ")}>
                  {cities.join(", ")} · {days.join(", ")}
                </p>
              </button>
            )
          })}
        </div>
      ) : null}
      <div role="group" aria-label="Filtrar carga" className="flex flex-wrap items-center gap-1.5">
        {filters.map(item => {
          const Icon = "icon" in item ? item.icon : null
          const active = filter === item.value
          return (
            <button key={item.value} type="button" aria-pressed={active}
              onClick={() => onFilter(active ? "all" : item.value)}
              className={cn("flex min-h-10 items-center gap-1.5 rounded-full border px-3 py-1 text-xs font-medium transition-colors sm:min-h-8",
                active ? "border-foreground bg-foreground text-background" : "border-lq-line hover:bg-muted")}>
              {Icon ? <Icon className="size-3.5" aria-hidden /> : null}
              {item.label} <strong className="tabular-nums">{item.count}</strong>
            </button>
          )
        })}
        {typeof filter === "number" ? (
          <Button size="sm" variant="ghost" onClick={() => onFilter("all")}>
            <X className="size-4" aria-hidden /> Quitar filtro de camión
          </Button>
        ) : null}
      </div>
    </div>
  )
}

export function SelectedOrdersBar({ selection, rows, assignments, trucks, onAssign, onClear }: {
  selection: ReadonlySet<number>
  rows: Order[]
  assignments: TruckAssignments
  trucks: DistribuidoraTruck[]
  onAssign: (truck: number | null) => void
  onClear: () => void
}) {
  const [value, setValue] = useState("")
  const truck = trucks.find(t => t.id === Number(value))
  const selected = rows.filter(row => selection.has(row.document_id))
  const current = summarizeLoad(selected)
  const next = truck && projectLoad(rows, assignments, selection, truck)
  const moving = selected.filter(row => assignments[row.document_id] != null && assignments[row.document_id] !== truck?.id).length
  return (
    <div className="sticky top-2 z-40 flex flex-wrap items-center gap-3 rounded-xl border border-primary/30 bg-card px-3 py-2.5 shadow-sm">
      <div className="flex-1 text-xs">
        <p className="whitespace-nowrap font-semibold">{selection.size} OC seleccionadas</p>
        <p className="mt-1 whitespace-nowrap tabular-nums">{clp.format(current.amount)} · {kilos(current)}</p>
        {current.weight.incomplete ? <p className={caution}>Peso incompleto</p> : null}
      </div>
      <select aria-label="Camión para la selección" value={value} onChange={e => setValue(e.target.value)}
        className="h-10 min-w-0 max-w-full rounded-lg border bg-background px-2 text-sm sm:h-9">
        <option value="">Selecciona un camión</option>
        {trucks.map(t => <option key={t.id} value={t.id}>{t.name} · {t.plate || "#" + t.id}</option>)}
        <option value="remove">Quitar camión</option>
      </select>
      {next || value === "remove" ? (
        <div className="min-w-[min(100%,13rem)] flex-1 space-y-1 text-xs" role="status">
          {next ? <><p>Carga resultante · {next.count} OC</p><Capacity load={next} /></> : null}
          {moving > 0 ? <p className={caution}>Se {truck ? "reasignan" : "liberan"} {moving} OC con camión.</p> : null}
        </div>
      ) : null}
      <div className="flex items-center gap-1">
        <Button type="button" disabled={!truck && value !== "remove"} onClick={() => onAssign(truck?.id ?? null)}>
          <Check className="size-4" aria-hidden /> {value === "remove" ? "Quitar camión" : "Asignar selección"}
        </Button>
        <Button type="button" variant="ghost" aria-label="Cancelar selección" size="icon" onClick={onClear}>
          <X className="size-4" aria-hidden />
        </Button>
      </div>
    </div>
  )
}
