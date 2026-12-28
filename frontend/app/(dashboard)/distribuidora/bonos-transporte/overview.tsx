import { useState } from "react"
import { ArrowUpRight, Boxes, ChevronRight, CircleDollarSign, ClipboardCheck, Route as RouteIcon, Search } from "lucide-react"

import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { cn } from "@/lib/utils"
import { actions, amount, dayLabel, money, normalize, percentage, timestamp } from "./display"
import { crewGaps, excluded, incompleteCrew, needsReview, type Report, type Route } from "./report"
import { VerdictLabel } from "./controls"

type Filter = "all" | "review" | "crew"
type View = "routes" | "people" | "history"
const filters = { all: "Todas", crew: "Falta equipo", review: "Por revisar" }

function RouteRow({ item, open }: { item: Route; open: () => void }) {
  const verdict = needsReview(item) ? "pending" : excluded(item) ? "excluded"
    : item.crew.some(p => p.status === "failed") ? "failed" : "met"
  const gaps = crewGaps(item)
  const hint = gaps[0] || (item.boxes_pending && "Verificar cajas") || item.flags[0]
  const crew = item.crew.map(p => p.name).join(" · ")
  return (
    <button type="button" onClick={open}
      className="grid w-full grid-cols-[1fr_auto] items-center gap-3 p-4 text-left transition-colors hover:bg-muted/50 lg:grid-cols-[1.1fr_1.6fr_1fr_0.9fr_1.35fr_auto]">
      <span>
        <span className="block font-semibold">{item.code}</span>
        <span className="text-xs text-muted-foreground">{dayLabel(item.date)} · {item.truck || "Sin camión"}</span>
      </span>
      <span className="order-3 col-span-2 min-w-0 break-words lg:order-none lg:col-auto">
        {crew || item.driver_name || "Sin tripulación"}
      </span>
      <span className="order-4 lg:order-none">
        <span className="font-semibold tabular-nums">{item.delivered}/{item.clients}</span>
        <span className="block text-xs text-muted-foreground">Entregas completas</span>
      </span>
      <span className="order-5 text-right lg:order-none lg:text-left">
        <span className="font-semibold tabular-nums">{excluded(item) ? "—" : amount(item.boxes)}</span>
        <span className="block text-xs text-muted-foreground">Cajas equivalentes</span>
      </span>
      <span className="text-right lg:text-left">
        <VerdictLabel status={verdict} />
        {hint && verdict === "pending" && <span className="mt-1 block max-w-40 truncate text-xs text-muted-foreground" title={hint}>{hint}</span>}
      </span>
      <ChevronRight className="hidden size-4 text-muted-foreground lg:block" />
    </button>
  )
}

export function Overview({ data, openPlan }: { data: Report; openPlan: (id: number) => void }) {
  const [view, setView] = useState<View>("routes")
  const [filter, setFilter] = useState<Filter>("all")
  const [text, setText] = useState("")
  const [person, setPerson] = useState("")
  const pending = data.routes.filter(needsReview).length
  const physical = data.routes.filter(r => !excluded(r))
  const estimated = data.people.filter(p => p.total != null)
  const needle = normalize(text)
  const rows = data.routes.filter(r => {
    if (person && !r.crew.some(p => p.key === person)) return false
    if (filter === "crew" && !incompleteCrew(r)) return false
    if (filter === "review" && !needsReview(r)) return false
    return !needle || normalize([r.code, r.truck, r.driver_name, ...r.crew.map(p => p.name)].join(" ")).includes(needle)
  })
  const counts = { all: data.routes.length, crew: data.routes.filter(incompleteCrew).length, review: pending }
  const focus = (tab: View, type: Filter = "all", key = "") => {
    setView(tab)
    setText("")
    setFilter(type)
    setPerson(key)
  }
  const metrics = [
    { icon: RouteIcon, title: "Rutas del mes", value: amount(data.routes.length),
      hint: amount(counts.crew) + " con tripulación incompleta", action: () => focus("routes") },
    { icon: ClipboardCheck, title: "Por revisar", value: amount(pending),
      hint: "Revisar rutas pendientes", action: () => focus("routes", "review") },
    { icon: Boxes, title: "Cajas entregadas", value: amount(physical.reduce((n, r) => n + r.boxes, 0)),
      hint: physical.some(r => r.boxes_pending) ? "Volumen provisional" : "Volumen físico sin duplicar" },
    { icon: CircleDollarSign, title: "Bonos estimados",
      value: estimated.length ? money(estimated.reduce((n, p) => n + (p.total ?? 0), 0)) : "—",
      hint: estimated.length + " de " + data.people.length + " personas con total", action: () => focus("people") },
  ]
  return (
    <>
      <div className="grid grid-cols-2 gap-2 sm:gap-3 xl:grid-cols-4">
        {metrics.map(({ title, value, hint, icon: Icon, action }, i) => {
          const Box = action ? "button" : "div"
          return (
            <Box key={title} onClick={action} className={cn(
              "flex min-w-0 flex-col items-start gap-1 rounded-xl border bg-card p-3 text-left sm:p-4",
              action && "cursor-pointer hover:border-primary/60",
              i === 1 && pending > 0 && "border-amber-500/50",
              i === 3 && "border-lq-graphite bg-lq-graphite text-lq-on-graphite",
            )}>
              <div className="mb-1 flex w-full items-center justify-between gap-1 text-xs font-medium sm:text-sm">
                {title}<Icon className={cn("size-4 shrink-0", i === 1 && pending > 0 && "text-amber-600 dark:text-amber-400")} />
              </div>
              <div className="break-all text-xl font-semibold tracking-tight tabular-nums sm:text-2xl">{value}</div>
              <div className={cn("text-xs", i === 3 ? "text-lq-on-graphite-muted" : "text-muted-foreground")}>{hint}</div>
            </Box>
          )
        })}
      </div>
      <section className="min-w-0 overflow-hidden rounded-xl border bg-card text-sm">
        <div className="flex gap-4 overflow-auto border-b px-4">
          {([["routes", "Rutas"], ["people", "Por persona"], ["history", "Historial"]] as const).map(([id, label]) =>
            <button key={id} type="button" aria-pressed={view === id} onClick={() => focus(id)}
              className={cn("shrink-0 border-b-2 py-3 font-semibold", view === id ? "border-primary text-foreground" : "border-transparent text-muted-foreground")}>
              {label}
            </button>,
          )}
        </div>
        {view === "routes" && (
          <>
            <div className="flex flex-wrap items-center justify-between gap-3 border-b p-3">
              <div className="flex flex-wrap gap-1">
                {(Object.keys(filters) as Filter[]).map(id => (
                  <Button type="button" key={id} size="sm" variant={filter === id ? "secondary" : "ghost"}
                    className={cn("px-2 text-xs", filter === id && "ring-1 ring-border")}
                    aria-pressed={filter === id} onClick={() => { setFilter(id); setPerson("") }}>
                    {filters[id]} <span className="tabular-nums text-muted-foreground">{counts[id]}</span>
                  </Button>
                ))}
              </div>
              <div className="relative w-full sm:w-64">
                <Search className="pointer-events-none absolute left-3 top-2.5 size-4 text-muted-foreground" />
                <Input aria-label="Buscar rutas" value={text} onChange={e => setText(e.target.value)}
                  placeholder="Plan, camión o persona" className="pl-9" />
              </div>
              {person && <Button size="sm" variant="outline" onClick={() => setPerson("")}>
                {data.people.find(p => p.key === person)?.name} · Quitar filtro
              </Button>}
            </div>
            <div className="divide-y">
              {rows.map(r => <RouteRow item={r} key={r.plan_id} open={() => openPlan(r.plan_id)} />)}
              {!rows.length && <p className="p-6 text-center text-muted-foreground">
                {data.routes.length ? "No hay rutas con estos filtros." : "Aún no hay despachos en este mes."}
              </p>}
            </div>
          </>
        )}
        {view === "people" && (
          <div className="divide-y">
            {data.people.map(p => (
              <article key={p.key} className="grid items-center gap-4 p-4 lg:grid-cols-[1.2fr_1fr_1fr_1fr]">
                <div className="min-w-0">
                  <button type="button" onClick={() => focus("routes", "all", p.key)}
                    className="inline-flex max-w-full items-center gap-1 text-left font-semibold hover:underline">
                    <span className="break-words">{p.name}</span><ArrowUpRight className="size-4 shrink-0" />
                  </button>
                  <div className="mt-1 text-xs text-muted-foreground">{p.pending} en revisión · {p.excluded} no evaluables</div>
                </div>
                <div>
                  <p className="font-medium">{p.met}/{p.evaluable} rutas {p.percent != null && "· " + percentage(p.percent)}</p>
                  <p className="text-xs text-muted-foreground">{p.evaluable ? money(p.route_bonus) : "Sin rutas evaluables"}</p>
                </div>
                <div>
                  <p className="font-medium">{amount(p.boxes)} cajas</p>
                  <p className="text-xs text-muted-foreground">{p.boxes_pending ? "Verificar volumen" : money(p.box_bonus)}</p>
                </div>
                <div className="lg:text-right">
                  <p className="text-xs text-muted-foreground">{p.pending ? "Estimación provisional" : "Total estimado"}</p>
                  <p className="text-base font-semibold tabular-nums">{p.total == null ? "En revisión" : money(p.total)}</p>
                </div>
              </article>
            ))}
            {!data.people.length && <p className="p-6 text-muted-foreground">Aún no hay participantes identificados para este mes.</p>}
            <p className="p-4 text-xs text-muted-foreground">Selecciona una persona para ver sus rutas. Las rutas en revisión no afectan el porcentaje de cumplimiento hasta su validación.</p>
          </div>
        )}
        {view === "history" && (
          <div className="divide-y">
            {data.history.map((entry, i) => (
              <article key={i} className="p-4">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <strong>{actions[entry.action] ?? entry.action}
                    {entry.plan_id && " · " + (data.routes.find(r => r.plan_id === entry.plan_id)?.code ?? entry.plan_id)}
                  </strong>
                  <span className="text-xs text-muted-foreground">{entry.actor} · {timestamp(entry.at)}</span>
                </div>
                <p className="mt-1 break-words">{entry.reason}</p>
              </article>
            ))}
            {!data.history.length && <p className="p-6 text-muted-foreground">Sin cambios registrados este mes.</p>}
          </div>
        )}
      </section>
    </>
  )
}
