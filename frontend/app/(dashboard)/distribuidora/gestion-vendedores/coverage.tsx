"use client"

import { useEffect, useRef, useState } from "react"
import { createPortal } from "react-dom"
import { Download, FolderOpen, Printer } from "lucide-react"
import { date } from "./recovery-model"
import {
  assign, bands, defaults, direct, filterRows, groups, initial, netTotal, otherGroups, reconcile, rowsFor, rule, validatePlan,
  type Filters, type Plan, type Report, type Row, type Seller,
} from "./coverage-model"

type Props = {
  active: boolean; sellers: Seller[]; today: string
  read: (path: string, init: RequestInit) => Promise<Report>
}
type Draft = {report: Report; plan: Plan}
const field = "rounded-lg border bg-background px-3 py-2 min-w-0 w-full text-sm text-foreground"
const button = "inline-flex items-center justify-center gap-2 rounded-lg border px-3 py-2 font-medium hover:bg-muted disabled:opacity-50"
const label = "grid min-w-0 gap-1 text-xs text-muted-foreground"
const money = new Intl.NumberFormat("es-CL",{style:"currency",currency:"CLP",maximumFractionDigits:0})
function total(rows: Row[]) {
  const net = netTotal(rows)
  return net == null ? "—" : money.format(net)
}
const distinct = (items: string[]) => Array.from(new Set(items)).sort((a,b) => a.localeCompare(b,"es"))
const caution = (r: Report) => [
  r.closed < r.expected && "Faltan cierres de ventas ("+r.closed+" de "+r.expected+" días completos).",
  !r.supplementary_complete && "Falta validar vales o boletas manuales.",
  r.in_progress && "El día de corte sigue en curso.",
].filter(Boolean).join(" ")

function netShare(selected: Row[], base: Row[], label: string) {
  if (selected.length === base.length) return ""
  const amount = netTotal(selected), total = netTotal(base)
  if (amount == null || total == null || total <= 0 || amount < 0) return ""
  const share = (100 * amount / total).toLocaleString("es-CL", {maximumFractionDigits:1})
  return " · " + share + "% del neto de " + label
}

// Print a separate document outside the fixed-height dashboard. Never print addresses or phone data.
export function CoverageSummary({report, plan, team, rows, selection, owner, caption, share}: Draft & {
  team: Seller[]; rows: Row[]; selection: Row[] | null; owner: string
  caption?: string; share?: string
}) {
  return <article id="coverage-report">
    <style>{`
      #coverage-report { display:none }
      @media print {
        body > *:not(#coverage-report) { display:none !important }
        html,body { height:auto!important; overflow:visible!important; background:white!important }
        #coverage-report { display:block; font:10pt/1.4 Arial,sans-serif; color:#202430 }
        #coverage-report h1 { margin:4mm 0 2mm; font-size:18pt; font-weight:bold }
        #coverage-report h2 { margin:6mm 0 2mm; color:#91203b; font-size:13pt; font-weight:bold }
        #coverage-report table { width:100%; font-size:9pt; border-collapse:collapse }
        #coverage-report tr { break-inside:avoid }
        #coverage-report td,#coverage-report th { color:#172333; padding:1.6mm 1mm; text-align:left; border-bottom:1px solid #ccd4da; overflow-wrap:break-word }
        #coverage-report td:first-child { max-width:58mm; overflow-wrap:anywhere }
        #coverage-report td:nth-last-child(2) { white-space:nowrap }
        #coverage-report th { color:#81203b }
        #coverage-report td:last-child,#coverage-report th:last-child { text-align:right; white-space:nowrap }
        #coverage-report h2 { break-after:avoid }
        #coverage-report table:last-child { break-before:avoid }
        #coverage-report p { margin:2mm 0 }
      }
    `}</style>
    La Quillotana · Bodega Central · Propuesta para gerencia
    <h1>Cobertura de {owner}</h1>
    <p>Desde el {date(plan.start)} · Regreso {plan.returnDate ? date(plan.returnDate) : "por confirmar"}</p>
    <p>Compras del {date(report.start)} al {date(report.cutoff)} · {rows.length} fichas · {rows.filter(r=>!r.assignee).length} por definir · Neto {total(rows)}</p>
    {caution(report) && <strong>Datos preliminares. {caution(report)}</strong>}
    <h2>Distribución de toda la cartera</h2>
    <table><thead><tr><th>Responsable y sectores</th><th>Fichas</th>{groups.map(g=><th key={g}>{g}</th>)}<th>Neto</th></tr></thead>
      <tbody>{team.map(s=>{
        const group=rows.filter(r=>r.assignee===s.code)
        return group.length>0 && <tr key={s.code}><td><b>{s.name}</b><br/>{distinct(group.map(r=>r.sector)).join(" · ")}</td>
          <td>{group.length}</td>{groups.map(g=><td key={g}>{group.filter(r=>r.action===g).length}</td>)}<td>{total(group)}</td></tr>
      })}</tbody></table>
    <p>{rule(plan.thresholds)} {otherGroups}</p>
    <p>Solo contacto agrupa a los demás compradores de los últimos 45 días. Reserva incluye las fichas en pausa o sin compra. El neto descuenta las notas de crédito. El guion indica información incompleta.</p>
    {selection && <><h2>{caption || "Detalle de la selección"} · {selection.length} fichas</h2>
      <p>Neto de la selección <b>{total(selection)}</b>{share}</p>
      <table><thead><tr><th>Cliente</th><th>Sector</th><th>Responsable</th><th>Grupo</th><th>Días de compra</th><th>Última</th><th>Neto</th></tr></thead>
        <tbody>{selection.map(r=><tr key={r.id}><td>{r.name}</td><td>{r.sector}</td>
          <td>{team.find(s=>s.code===r.assignee)?.name}</td><td>{r.frequency}{r.byAmount?" · Por monto":""}</td><td>{r.days}</td><td>{r.last?date(r.last):"—"}</td><td>{r.net==null?"—":money.format(r.net)}</td></tr>)}</tbody></table></>}
  </article>
}

export function CoverageBoard({active, sellers, today, read}: Props) {
  const [draft, setDraft] = useState<Draft>()
  const [cutoff, setCutoff] = useState(today)
  const [filters, setFilters] = useState(initial)
  const [bulk, setBulk] = useState("*")
  const [byNet, setByNet] = useState(false)
  const [busy, setBusy] = useState(false)
  const [dirty, setDirty] = useState(false)
  const [error, setError] = useState("")
  const [notice, setNotice] = useState("")
  const file = useRef<HTMLInputElement>(null)
  const current = useRef<AbortController | null>(null)
  useEffect(()=>()=>current.current?.abort(),[])
  useEffect(()=>{
    if (!dirty) return
    function warn(event: BeforeUnloadEvent){event.preventDefault();event.returnValue=true}
    window.addEventListener("beforeunload",warn)
    return ()=>window.removeEventListener("beforeunload",warn)
  },[dirty])

  function filter(change: Partial<Filters>) {
    setFilters(f=>({...f,...change}))
    setBulk("*")
  }

  async function load(source: string | File) {
    if (busy || !source) return
    const refresh = source === draft?.plan.seller
    if (!refresh && dirty && !window.confirm("Hay cambios sin descargar. ¿Reemplazar la propuesta actual?")) return
    const ctrl = new AbortController()
    current.current = ctrl
    setBusy(true)
    setError("")
    try {
      let prior = refresh ? draft?.plan : undefined
      if (typeof source !== "string") {
        if (source.size > 2_000_000) throw Error("El archivo supera 2 MB.")
        prior = validatePlan(JSON.parse(await source.text()), sellers, today)
      }
      const code = typeof source === "string" ? source : prior!.seller
      const day = typeof source === "string" ? cutoff : prior!.cutoff
      const report = await read("/coverage/"+encodeURIComponent(code)+"?cutoff="+day, {signal:ctrl.signal})
      if (ctrl.signal.aborted) return
      if (report.seller !== code || report.cutoff !== day) throw Error("El titular o el corte no coinciden con la consulta.")
      const {plan,added,removed} = reconcile(report,today,prior)
      setDraft({plan,report})
      setDirty(!!(refresh && (dirty || prior?.cutoff !== day)) || !!added || !!removed)
      setCutoff(day)
      setNotice(added || removed ? "El rutero cambió. Fichas nuevas por definir: "+added+". Fuera de la cartera actual: "+removed+"." : "")
      if (!refresh) {filter(initial);setByNet(false)}
    } catch (e) {
      if (!ctrl.signal.aborted) setError(e instanceof SyntaxError ? "El archivo no contiene JSON válido." :
        e instanceof Error ? e.message : "No se pudo abrir la cobertura.")
    } finally {
      if (!ctrl.signal.aborted) setBusy(false)
    }
  }

  function download(plan: Plan) {
    const url = URL.createObjectURL(new Blob([JSON.stringify(plan)],{type:"application/json"}))
    const link = document.createElement("a")
    link.download = "Cobertura-"+plan.seller+"-"+plan.cutoff+".json"
    link.href = url
    link.click()
    setTimeout(()=>URL.revokeObjectURL(url),30000)
    setDirty(false)
  }

  if (!active) return null
  const plan = draft?.plan
  const thresholds = plan?.thresholds ?? defaults
  const team = [
    ...sellers.filter(s=>s.code!==plan?.seller),
    {code:direct,name:"Atención directa"}, {code:"",name:"Por definir"},
  ]
  const owner = sellers.find(s=>s.code===plan?.seller)?.name
  const invalid = !plan?.start || !!(plan.returnDate && plan.returnDate <= plan.start)
  const stale = cutoff !== plan?.cutoff
  const rows = draft ? rowsFor(draft.report,draft.plan) : []
  const selected = filterRows(rows,filters)
  const pool = filters.assignee==="*" ? rows : rows.filter(r=>r.assignee===filters.assignee)
  const area = team.find(s=>s.code===filters.assignee)?.name ?? "toda la cartera"
  const share = netShare(selected, pool, area)
  const caption = [area, filters.sector, filters.frequency, filters.missing && "Sin teléfono"].filter(Boolean).join(" · ")
  if (byNet) selected.sort((a,b)=>a.net==null ? (b.net==null?0:1) : b.net==null ? -1 : b.net-a.net)
  const options = team.map(s=><option key={s.code} value={s.code}>{s.name}</option>)
  function edit(next: Plan) {
    if (!draft) return
    setDraft({...draft,plan:next})
    setDirty(true)
    setBulk("*")
  }
  return <section className="space-y-4 text-sm">
    <fieldset className="min-w-0 space-y-4" disabled={busy}>
      <div className="space-y-4 rounded-xl border bg-card p-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div><h2 className="text-lg font-semibold">Cobertura de vacaciones</h2>
            <p className="text-muted-foreground">Simulación privada. El rutero y la app siguen sin cambios.</p></div>
          <div className="flex flex-wrap gap-2">
            <input type="file" accept=".json,application/json" hidden ref={file} onChange={e=>{
              const f=e.target.files?.[0]
              e.target.value=""
              if(f)void load(f)
            }}/>
            <button className={button} onClick={()=>file.current?.click()}><FolderOpen size={16}/>Abrir propuesta</button>
            {draft && <><button className={button} disabled={invalid||stale} onClick={()=>download(draft.plan)}>
              <Download size={16}/>Descargar propuesta</button>
              <button className="inline-flex items-center gap-2 rounded-lg bg-primary px-3 py-2 font-medium text-primary-foreground disabled:opacity-50"
                disabled={invalid||stale} onClick={()=>window.print()}><Printer size={16}/>Informe para gerencia</button></>}
          </div>
        </div>
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-[1.3fr_1fr_1fr_1fr_auto] lg:items-end">
          <label className={label}>Titular
            <select className={field} value={plan?.seller??""} onChange={e=>void load(e.target.value)}>
              <option disabled value="">Elegir vendedor</option>{sellers.map(s=><option key={s.code} value={s.code}>{s.name}</option>)}
            </select></label>
          <label className={label}>Compras hasta
            <input className={field} type="date" value={cutoff} max={today} onChange={e=>setCutoff(e.target.value||today)}/></label>
          {draft && <>
            <label className={label}>Inicio de cobertura<input className={field} type="date" value={draft.plan.start}
              onChange={e=>edit({...draft.plan,start:e.target.value})}/></label>
            <label className={label}>Regreso opcional<input className={field} type="date" value={draft.plan.returnDate}
              onChange={e=>edit({...draft.plan,returnDate:e.target.value})}/></label>
            <button className={button} disabled={cutoff>today} onClick={()=>void load(draft.plan.seller)}>{stale?"Aplicar corte":"Actualizar"}</button>
          </>}
        </div>
        {cutoff>today && <p role="alert">El corte no puede ser posterior a hoy.</p>}
        {draft && invalid && <p role="alert">Elige un inicio y deja el regreso vacío o indica una fecha posterior al inicio.</p>}
        {draft && stale && <p role="status">Aplica el nuevo corte. La vista actual corresponde al {date(draft.report.cutoff)}.</p>}
        {dirty && <p className="text-amber-700 dark:text-amber-300">Descarga la propuesta para conservar tus cambios al salir.</p>}
        {!draft && !busy && <p className="text-muted-foreground">Elige al titular para distribuir su cartera o abre un archivo de propuesta (.json).</p>}
      </div>
      {busy && <p role="status">Consultando compras…</p>}
      {error && <p role="alert" className="text-destructive">{error}</p>}
      {notice && <p role="status">{notice}</p>}
      {draft && <>
        <div className="grid grid-cols-2 gap-2 lg:grid-cols-[repeat(auto-fit,minmax(145px,1fr))]">
          {[{code:"*",name:"Toda la cartera"},...team].map(s=>{
            const group=s.code==="*"?rows:rows.filter(r=>r.assignee===s.code)
            return <button key={s.code} aria-pressed={filters.assignee===s.code}
              className="rounded-xl border bg-card p-3 text-left hover:bg-muted aria-pressed:border-primary aria-pressed:ring-1 aria-pressed:ring-primary"
              onClick={()=>filter({...initial,assignee:s.code})}>
              <span className="block font-medium">{s.name}</span>
              <b className="text-2xl tabular-nums">{group.length}</b>
              <span className="block text-xs text-emerald-700 dark:text-emerald-300">{group.filter(r=>r.priority).length} prioritarios</span>
              <span className="block text-xs text-muted-foreground">{group.filter(r=>r.frequency===bands[0]).length} frecuentes · {group.filter(r=>r.byAmount).length} por monto</span>
            </button>
          })}
        </div>
        <div className="space-y-1">
          <p>Compras del {date(draft.report.start)} al {date(draft.report.cutoff)} · Cada día cuenta una vez por cliente.</p>
          <details className="text-muted-foreground"><summary className="cursor-pointer">Ajustar el criterio de prioridad</summary>
            <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4 items-end py-3">
              <label className={label}>Días de compra mínimos
                <select className={field} value={thresholds.days}
                  onChange={e=>edit({...draft.plan,thresholds:{...thresholds,days:Number(e.target.value)}})}>
                  {Array.from({length:29},(_,i)=><option key={i} value={i+2}>{i+2}</option>)}
                </select>
              </label>
              <label className={label}>Meses distintos mínimos
                <select className={field} value={thresholds.months}
                  onChange={e=>edit({...draft.plan,thresholds:{...thresholds,months:Number(e.target.value)}})}>
                  {[1,2,3,4].map(n=><option key={n} value={n}>{n}</option>)}
                </select>
              </label>
              <label className={label}>Excepción por neto acumulado
                <select className={field} value={thresholds.amount}
                  onChange={e=>edit({...draft.plan,thresholds:{...thresholds,amount:Number(e.target.value) as typeof thresholds.amount}})}>
                  {[0,500000,1000000,2000000,5000000].map(n=><option key={n} value={n}>{n?money.format(n):"Solo frecuencia"}</option>)}
                </select>
              </label>
              <button className={button} onClick={()=>edit({...draft.plan,thresholds:defaults})}>Restablecer criterio</button>
            </div>
            <p className="py-1">{rule(thresholds)} {otherGroups} Solo contacto agrupa a los demás compradores de los últimos 45 días. Reserva incluye las fichas en pausa o sin compra. El neto incluye las notas de crédito del período. El guion indica que falta información.</p></details>
          {caution(draft.report) && <p role="status" className="text-amber-700 dark:text-amber-300">Datos preliminares. {caution(draft.report)}</p>}
        </div>
        <div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-4">
          <input className={field} aria-label="Buscar cliente" placeholder="Cliente, código o dirección" type="search"
            value={filters.query} onChange={e=>filter({query:e.target.value})}/>
          <select className={field} aria-label="Sector" value={filters.sector} onChange={e=>filter({sector:e.target.value})}>
            <option value="">Todos los sectores</option>
            {distinct(rows.map(r=>r.sector)).map(s=><option key={s}>{s}</option>)}
          </select>
          <select className={field} aria-label="Frecuencia de compra" value={filters.frequency} onChange={e=>filter({frequency:e.target.value})}>
            <option value="">Todas las frecuencias</option>
            {[groups,bands].map((list,i)=><optgroup key={i} label={i?"Frecuencia":"Gestión sugerida"}>
              {list.map(b=><option key={b} value={b}>{b} ({filterRows(rows,{...filters,frequency:b}).length})</option>)}
            </optgroup>)}
          </select>
          <select className={field} aria-label="Ordenar por" value={byNet?"net":"frequency"} onChange={e=>setByNet(e.target.value==="net")}>
            <option value="frequency">Prioritarios primero</option><option value="net">Mayor neto primero</option>
          </select>
        </div>
        <div className="flex flex-wrap items-center gap-3">
          <strong>{selected.length} de {pool.length} fichas</strong>
          <span>Neto de la selección <b className="tabular-nums">{total(selected)}</b>{share}</span>
          <label className="inline-flex items-center gap-2"><input type="checkbox" checked={filters.missing} onChange={e=>filter({missing:e.target.checked})}/>Sin teléfono</label>
          <button className="underline" onClick={()=>filter(initial)}>Ver todo</button>
          {filters.sector && !!selected.length && <div className="ml-auto flex max-w-full gap-2">
            <select className={field} aria-label="Responsable del grupo" value={bulk} onChange={e=>setBulk(e.target.value)}>
              <option disabled value="*">Reemplazo para la selección</option>{options}
            </select>
            <button className={button+" whitespace-nowrap"} disabled={bulk==="*"} onClick={()=>{
              if(window.confirm("¿Dejar "+selected.length+" fichas visibles de "+filters.sector+" a cargo de "+team.find(s=>s.code===bulk)?.name+" en esta propuesta?"))
                edit(assign(draft.plan,selected,bulk))
            }}>Asignar {selected.length}</button>
          </div>}
        </div>
        <p className="text-xs text-muted-foreground">Filtra por sector para asignar varias fichas. El informe incluye la distribución completa y, si filtras, el detalle de la selección.</p>
        {selected.length ? <div className="max-h-[65vh] overflow-auto rounded-xl border bg-card">
          <table className="w-full min-w-[830px] text-left tabular-nums">
            <thead className="sticky top-0 bg-muted text-xs text-muted-foreground">
              <tr>{["Cliente · Sector","Rutero original","Frecuencia","Última compra","Neto del período","Reemplazo"].map(h=><th key={h} className="p-3">{h}</th>)}</tr>
            </thead>
            <tbody>{selected.map(r=><tr key={r.id} className="border-t hover:bg-muted/40">
              <td className="max-w-60 break-words p-3"><b>{r.name}</b><span className="block text-xs text-muted-foreground">#{r.id} · {r.sector}</span>
                {!r.has_phone && <span className="text-xs text-amber-700 dark:text-amber-300">Sin teléfono</span>}</td>
              <td className="p-3">{r.phone_only?"Teléfono":r.day||"Sin día"}</td>
              <td className="p-3"><b className={r.frequency===bands[0]?"text-emerald-700 dark:text-emerald-300":""}>{r.frequency}</b>
                {r.byAmount && <span className="block text-xs font-medium text-emerald-700 dark:text-emerald-300">Por monto</span>}
                <span className="block text-xs text-muted-foreground">{r.days} {r.days===1?"día":"días"} · {r.months} {r.months===1?"mes":"meses"}</span></td>
              <td className="p-3">{r.last?date(r.last):"—"}<span className="block text-xs text-muted-foreground">{r.days30} {r.days30===1?"día":"días"} de los últimos 30</span></td>
              <td className="p-3">{r.net==null?"—":money.format(r.net)}</td>
              <td className="p-3"><select className={field} aria-label={"Reemplazo de "+r.name} value={r.assignee}
                onChange={e=>edit(assign(draft.plan,[r],e.target.value))}>{options}</select></td>
            </tr>)}</tbody>
          </table>
        </div> : <p>Sin fichas para esta selección.</p>}
        {owner && !invalid && !stale && createPortal(<CoverageSummary {...draft} owner={owner} rows={rows} team={team} caption={caption} share={share}
          selection={Object.keys(initial).some(key=>filters[key as keyof Filters]!==initial[key as keyof Filters])?selected:null}/>,document.body)}
      </>}
    </fieldset>
  </section>
}
