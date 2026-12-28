import { useEffect, useState } from "react"
import { ChevronDown } from "lucide-react"
import { Dialog, DialogContent, DialogTitle, DialogTrigger } from "@/components/ui/dialog"
import { Detail } from "./portfolio"
import { date } from "./recovery-model"
import {
  filterOpportunities, initial, netDrop, quantity, views,
  type Opportunity, type OpportunityReport, type ProductChange, type View,
} from "./opportunity-model"

type Seller = {code: string; name: string}
type Read = (path: string, init: RequestInit) => Promise<OpportunityReport>
const money = new Intl.NumberFormat("es-CL", {style: "currency", currency: "CLP", maximumFractionDigits: 0})
const field = "min-w-0 rounded-lg border bg-background px-3 py-2"
const label = (p: ProductChange) => [p.name, p.description].filter(Boolean).join(" · ") || "Variante "+p.variant_id
const distinct = (values: (string|null)[]) =>
  Array.from(new Set(values.filter((v): v is string => !!v))).sort((a,b) => a.localeCompare(b,"es"))

function earlier(through: string, days: number) {
  const d = new Date(through.slice(0,10)+"T00:00:00Z")
  d.setUTCDate(d.getUTCDate()-days)
  return date(d.toISOString())
}

function CustomerRow({row, sellers}: {row: Opportunity; sellers: Seller[]}) {
  const first = row.products[0]
  const seller = sellers.find(s => s.code === row.seller)?.name || row.seller
  const reason = row.ordered_today ? "Con OC hoy" : row.sustained ? "Prioridad alta" : row.risk ? "Baja de neto" : "Cambio de productos"
  const drop = netDrop(row)
  return <details className="group border-b last:border-b-0">
    <summary className="grid cursor-pointer list-none items-center gap-2 p-4 hover:bg-muted/50 sm:grid-cols-[1fr_auto] lg:grid-cols-[1fr_1.2fr_auto]">
      <span className="min-w-0 break-words">
        <strong>{row.name}</strong>
        <span className="block text-xs text-muted-foreground">{seller} · {row.city || "Sin comuna"}</span>
      </span>
      <span className="min-w-0 break-words sm:row-start-2 lg:row-start-auto">
        {first ? <>{label(first)}
          <span className="block text-xs text-muted-foreground">
            {first.status === "lost" ? "Sin recompra" : "Menos unidades"} · {quantity(first.before_units,first.units_per_box)} → {quantity(first.recent_units,first.units_per_box)}
            {row.products.length > 1 && " · +"+(row.products.length-1)+" más"}
          </span>
        </> : <>{row.recent_days < row.before_days ? "Compró con menor frecuencia" : "Menor neto por día de compra"}</>}
      </span>
      <span className="flex items-center justify-between gap-3 sm:col-start-2 sm:row-span-2 sm:row-start-1 sm:text-right lg:col-start-3 lg:row-span-1 lg:w-48">
        <span className="flex flex-wrap gap-x-2 sm:block sm:flex-1">
          <b className={row.sustained && !row.ordered_today ? "text-amber-700 dark:text-amber-300" : ""}>{reason}</b>
          {row.risk && <span className="tabular-nums sm:block">{money.format(drop)} menos · −{Math.round(100*drop/row.before_net)}%</span>}
        </span>
        <ChevronDown aria-hidden className="size-4 shrink-0 group-open:rotate-180"/>
      </span>
    </summary>
    <div className="space-y-3 bg-muted/30 p-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <p>Neto del cliente · <b>{money.format(row.before_net)} → {money.format(row.recent_net)}</b></p>
          <p className="text-xs text-muted-foreground">Días con compra · {row.before_days} → {row.recent_days} · Última compra el {date(row.last_purchase)}</p>
        </div>
        <Dialog>
          <DialogTrigger className={field}>Ver ficha y gestiones</DialogTrigger>
          <DialogContent aria-describedby={undefined} className="sm:max-w-2xl">
            <DialogTitle className="sr-only">Ficha de {row.name}</DialogTitle>
            <Detail id={row.id} sellers={sellers}/>
          </DialogContent>
        </Dialog>
      </div>
      {row.products.map(p => <div key={p.variant_id} className="flex flex-wrap justify-between gap-x-4 border-t pt-2">
        <div className="min-w-0 break-words">{label(p)}
          <p className="text-xs text-muted-foreground">{p.category && p.category+" · "}Última compra el {date(p.last_purchase)}</p>
        </div>
        <div className="tabular-nums sm:text-right">{quantity(p.before_units,p.units_per_box)} → {quantity(p.recent_units,p.units_per_box)}
          <p className="text-xs font-semibold">{p.status === "lost" ? "Sin recompra" : "Menos unidades"}</p>
        </div>
      </div>)}
    </div>
  </details>
}

export function OpportunityBoard({sellers, read}: {sellers: Seller[]; read: Read}) {
  const [report,setReport] = useState<OpportunityReport>()
  const [error,setError] = useState(false)
  const [revision,retry] = useState(0)
  const [filters,setFilters] = useState(initial)
  // The page's Actualizar button refreshes the team list. Keep the filters in place.
  useEffect(() => {
    const c = new AbortController()
    setReport(undefined)
    setError(false)
    read("/opportunities", {signal:c.signal}).then(data => {
      if (!c.signal.aborted) setReport(data)
    }).catch(() => { if (!c.signal.aborted) setError(true) })
    return () => c.abort()
  }, [read, revision, sellers])
  if (error) return <p role="alert">No se pudieron consultar las oportunidades. <button className={field} onClick={()=>retry(n=>n+1)}>Reintentar</button></p>
  if (!report) return <p role="status">Revisando ventas de Bodega Central…</p>
  return <OpportunityList report={report} sellers={sellers} filters={filters} onChange={setFilters}/>
}

export function OpportunityList({report, sellers, filters, onChange}: {
  report: OpportunityReport
  sellers: Seller[]
  filters: typeof initial
  onChange: (filters: typeof initial) => void
}) {
  const [limit,setLimit] = useState(20)
  if (!report.complete) return <p role="status">Faltan datos de ventas para comparar hasta el {date(report.through)}. Actualiza después del próximo cierre.</p>

  const {rows,counts,risks,gap} = filterOpportunities(report,filters)
  const warnings = [
    !report.supplementary_complete && "Vales o boletas manuales en revisión. Cifras preliminares.",
    !report.baseline_complete && "Falta cerrar el período más antiguo para evaluar la prioridad alta.",
    !report.orders_complete && "Revisa las OC de hoy en Bsale antes de contactar. Faltan datos de pedidos.",
    !report.products_complete ? "Detalle de productos incompleto. Solo se muestran bajas de neto."
      : report.omitted_products > 0 && ("Clientes sin comparación de productos por notas de crédito o detalle incompleto · "+report.omitted_products),
  ].filter(Boolean)
  const team = report.items.filter(r => !filters.seller || filters.seller === r.seller)
  const cities = distinct(team.map(r => r.city).concat(filters.city))
  const categories = distinct(team.flatMap(r => r.products.map(p => p.category)).concat(filters.category))
  const change = (patch: Partial<typeof initial>) => {
    onChange({...filters,...patch})
    setLimit(20)
  }
  return <section aria-label="Oportunidades de venta" className="space-y-3 text-sm">
    <header className="flex flex-wrap items-start justify-between gap-2">
      <div>
        <h2 className="text-lg font-semibold">Clientes activos con cambios de compra</h2>
        <p className="text-xs text-muted-foreground">Del {earlier(report.through,55)} al {earlier(report.through,28)} → Del {earlier(report.through,27)} al {date(report.through)}</p>
      </div>
      <details className="max-w-md text-xs leading-5 text-muted-foreground">
        <summary className="cursor-pointer font-semibold">Criterios de prioridad</summary>
        <p>Comparamos períodos de 28 días cerrados. La baja de neto descuenta notas de crédito y exige una caída de al menos 30%, con compras en tres días o más del período anterior y al menos uno del reciente.</p>
        <p>Damos prioridad alta si el neto reciente también cayó al menos 30% frente al período previo a esos dos, con compras en dos días o más.</p>
        <p>Mostramos productos comprados en al menos dos días del período anterior que dejaron de aparecer o bajaron al menos 30% en unidades. Un cliente puede seguir comprando lo mismo en pesos y cambiar de productos.</p>
      </details>
    </header>
    {warnings.length>0 && <p role="status" className="rounded-lg bg-amber-500/10 px-3 py-2 text-xs leading-5 text-amber-900 dark:text-amber-200">{warnings.join(" ")}</p>}
    <div className="grid grid-cols-2 gap-2 lg:grid-cols-4">
      <select aria-label="Vendedor" className={field} value={filters.seller} onChange={e=>change({seller:e.target.value, city:"", category:""})}>
        <option value="">Todos los vendedores</option>{sellers.map(s=><option key={s.code} value={s.code}>{s.name}</option>)}
      </select>
      <select aria-label="Comuna" className={field} value={filters.city} onChange={e=>change({city:e.target.value})}>
        <option value="">Todas las comunas</option>{cities.map(c=><option key={c}>{c}</option>)}
      </select>
      <select aria-label="Categoría" className={field} value={filters.category} onChange={e=>change({category:e.target.value})}>
        <option value="">Todas las categorías</option>{categories.map(c=><option key={c}>{c}</option>)}
      </select>
      <input className={field} type="search" aria-label="Cliente, producto o formato" placeholder="Cliente, producto o formato" value={filters.query} onChange={e=>change({query:e.target.value})}/>
    </div>
    <div className="flex flex-wrap gap-1">
      {(Object.keys(views) as View[]).map(view => <button key={view} aria-pressed={filters.view === view}
        onClick={()=>change({view})}
        className="rounded-lg px-3 py-2 text-xs font-semibold hover:bg-muted aria-pressed:bg-rose-700 aria-pressed:text-white">
        {views[view]} · {counts[view]}</button>)}
      <button className="ml-auto px-2 text-xs underline" onClick={()=>change(initial)}>Limpiar filtros</button>
    </div>
    <div className="rounded-xl border bg-card">
      <div role="status" className="flex flex-wrap justify-between gap-2 border-b px-4 py-3 text-xs">
        <span>{rows.length} {rows.length===1?"cliente":"clientes"}{filters.view!=="ordered" && report.orders_complete && " · Las OC de hoy se muestran aparte"}</span>
        {risks>0 && <span>{risks} con baja de neto · <b>{money.format(gap)} menos en total</b></span>}
      </div>
      {rows.slice(0,limit).map(row => <CustomerRow key={row.id} row={row} sellers={sellers}/>)}
      {!rows.length && <p className="p-5 text-muted-foreground">Sin clientes para estos filtros.</p>}
      {limit<rows.length && <button className="w-full p-3 font-semibold" onClick={()=>setLimit(limit+20)}>Ver más clientes</button>}
    </div>
    <p className="text-xs text-muted-foreground">Los montos corresponden al neto completo de cada cliente en su rutero actual, incluso al filtrar por producto. La diferencia histórica no garantiza una venta futura.</p>
  </section>
}
