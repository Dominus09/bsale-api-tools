"use client"

import { useCallback, useEffect, useRef, useState } from "react"
import {CoverageBoard} from "./coverage"
import {RecoveryBoard} from "./recovery-board"
import {OpportunityBoard} from "./opportunities"
import {Overview} from "./overview"
import {DiscountRequests} from "./discount-requests"
import {ContactInbox} from "./contact-inbox"
import {Portfolio} from "./portfolio"
import {StrategyEditor,FocusEditor} from "./publications"
import { CalendarDays, RefreshCw, Users } from "lucide-react"
import { Button } from "@/components/ui/button"
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card"
import { Badge } from "@/components/ui/badge"
import { getApiBaseUrl } from "@/lib/api-base"
import { getAuthHeaders } from "@/lib/api"
import { useAuthMe } from "@/lib/use-auth-me"

type SellerRow={calls?:number;reached?:number;code:string;name:string;user_id:number|null;user_name:string|null;journey_id:number|null;started_at:string|null;planned:number;legacy_activity:boolean;attention_progress?:{visited:number;not_visited:number;contacted:number;not_contacted:number;pending:number}|null}
type Candidates={start:string;end:string;items:{id:number;name:string;city:string|null;last_sale:string;purchases:number;codes:string[];inactive:boolean}[]}
type State={achao?:{revision:number;anchor_day:string|null}|null;date:string;items:SellerRow[];eligible_users:{id:number;name:string}[];can_assign:boolean}
const base="/distribuidora/sales-management"
async function request<T=State>(path:string,init?:RequestInit):Promise<T>{
  const response=await fetch(getApiBaseUrl()+base+path,{...init,headers:{...getAuthHeaders(),"Content-Type":"application/json"},cache:"no-store"})
  const body=await response.json().catch(()=>null)
  if(!response.ok)throw new Error(typeof body?.detail==="string"?body.detail:"Error HTTP "+response.status)
  return body as T
}

type Month = {
  month:string; closed:number; expected:number; buyers?:number; gross?:number; net?:number|null
  sectors?:Record<string,{buyers:number;gross:number;net:number|null}>
  losses?:{id:number;name:string;route:string|null;sector:string;stopped:boolean;gross:number;net:number|null}[]
  retained?:number; left?:number; added?:number
}
const pesos = new Intl.NumberFormat("es-CL",{style:"currency",currency:"CLP",maximumFractionDigits:0})
const monthName = new Intl.DateTimeFormat("es-CL",{month:"long",year:"numeric",timeZone:"UTC"})

type Plan={revision:number;day:string;net_goal:number|null;client_goal:number|null;offers:string;focus:string}
function PlanEditor({sellers}:{sellers:SellerRow[]}){
  const [code,select]=useState("")
  const [plan,set]=useState<Plan|null>(null)
  const [message,notify]=useState("")
  const [busy,lock]=useState(false)
  const [revision,reload]=useState(0)
  const path="/plan/"+encodeURIComponent(code)
  useEffect(()=>{
    set(null);notify("")
    if(!code)return
    const ctrl=new AbortController()
    void request<Plan|null>(path,{signal:ctrl.signal}).then(p=>{
      if(ctrl.signal.aborted)return
      set(p)
      if(!p)notify("Pendiente de habilitar con la migración 074.")
    }).catch(()=>{if(!ctrl.signal.aborted)notify("No se pudo cargar el plan.")})
    return ()=>ctrl.abort()
  },[code,path,revision])
  async function save(f:FormData){
    if(!plan||busy)return
    lock(true);notify("")
    const body={...plan,net_goal:Number(f.get("net"))||null,client_goal:Number(f.get("clients"))||null,focus:plan.focus,offers:plan.offers}
    try{
      set(await request<Plan>(path,{method:"PUT",body:JSON.stringify(body)}))
      notify("Plan publicado.")
    }catch(e){notify(e instanceof Error?e.message:"No se confirmó la publicación.")}
    finally{lock(false)}
  }
  const field="block w-full rounded-md border p-2 bg-background"
  return <Card><CardHeader><CardTitle>Metas comerciales</CardTitle></CardHeader><CardContent className="space-y-3 text-sm">
    <select className={field} aria-label="Vendedor" disabled={busy} value={code} onChange={e=>{set(null);select(e.target.value)}}>
      <option value="">Selecciona un vendedor</option>{sellers.map(s=><option key={s.code} value={s.code}>{s.name}</option>)}
    </select>
    {plan&&<form key={code+plan.revision} onSubmit={e=>{e.preventDefault();void save(new FormData(e.currentTarget))}} className="grid gap-3 md:grid-cols-2">
      <label>Meta neta del mes · CLP<input type="number" name="net" min={1} max={1e12} className={field} defaultValue={plan.net_goal??""}/></label>
      <label>Meta de clientes del mes<input type="number" name="clients" min={1} max={100000} className={field} defaultValue={plan.client_goal??""}/></label>
      <Button disabled={busy} type="submit">Publicar para este vendedor</Button>
    </form>}
    {message&&<p role="status">{message}</p>}
    {code&&<Button disabled={busy} variant="outline" onClick={()=>reload(n=>n+1)}>Recargar plan</Button>}
  </CardContent></Card>
}

type DailyOrders={date:string;excluded:number;items:{code:string;orders:number;customers:number;net:number|null;synced:string|null}[]}
function OrderPanel({sellers}:{sellers:SellerRow[]}){
  const [data,set]=useState<DailyOrders|null>(null)
  const [error,fail]=useState(false)
  const [rev,reload]=useState(0)
  useEffect(()=>{
    let last:AbortController|undefined
    function read(){
      if(document.hidden)return
      last?.abort()
      const c=new AbortController()
      last=c
      void request<DailyOrders>("/orders",{signal:c.signal}).then(v=>{
        if(!c.signal.aborted){set(v);fail(false)}
      }).catch(()=>{if(!c.signal.aborted){set(null);fail(true)}})
    }
    read()
    const timer=setInterval(read,60000)
    document.addEventListener("visibilitychange",read)
    return ()=>{last?.abort();clearInterval(timer);document.removeEventListener("visibilitychange",read)}
  },[rev])
  return <Card><CardHeader><CardTitle className="flex items-center justify-between">Pedidos de hoy · Bodega Central<Button variant="outline" onClick={()=>reload(n=>n+1)}>Actualizar OC</Button></CardTitle></CardHeader>
  <CardContent className="space-y-3 text-sm">
    {data?<><div className="overflow-x-auto"><table className="w-full text-right tabular-nums">
    <thead><tr><th className="text-left">Vendedor</th><th>OC</th><th>Clientes únicos</th><th>Neto en pedidos</th><th>Última OC sincronizada</th></tr></thead>
    <tbody>{data.items.map(r=><tr key={r.code} className="border-b"><td className="py-2 text-left">{sellers.find(s=>s.code===r.code)?.name??r.code}</td><td>{r.orders}</td><td>{r.customers}</td><td>{r.net==null?"Sin neto":pesos.format(r.net)}</td><td>{r.synced?new Date(r.synced).toLocaleTimeString("es-CL",{timeZone:"America/Santiago"}):"—"}</td></tr>)}</tbody>
    <tfoot><tr className="font-bold"><td className="text-left">Equipo</td><td>{data.items.reduce((n,r)=>n+r.orders,0)}</td><td>—</td><td>{data.items.some(r=>r.net==null)?"Incompleto":pesos.format(data.items.reduce((n,r)=>n+(r.net??0),0))}</td><td/></tr></tfoot>
    </table></div>
    <p className="text-muted-foreground">{data.date} · OC 33 activas por emisión. Consulta cada minuto sobre datos sincronizados. Se excluyen {data.excluded} registros fuera del equipo o sin atribución única. No suma facturación.</p></>:<p>{error?"No se pudo consultar pedidos.":"Consultando pedidos…"}</p>}
  </CardContent></Card>
}

function QuellonPanel({date}:{date:string}){
  const [months,setMonths]=useState<Month[]>([])
  const [failed,setFailed]=useState(false)
  const [revision,reload]=useState(0)
  const [gross,setGross]=useState(true)
  useEffect(()=>{
    const controller=new AbortController()
    setFailed(false)
    setMonths([])
    void request<{months:Month[]}>("/quellon",{signal:controller.signal})
      .then(data=>{if(!controller.signal.aborted)setMonths(data.months)})
      .catch(()=>{if(!controller.signal.aborted)setFailed(true)})
    return ()=>controller.abort()
  },[date,revision])
  const metric=gross?"gross":"net"
  const peak=Math.max(1,...months.map(m=>m[metric]??0))
  return <Card className="overflow-hidden">
    <CardHeader className="flex flex-wrap items-center justify-between gap-3 sm:flex-row">
      <div><p className="mb-1 text-xs font-semibold uppercase tracking-wider text-muted-foreground">Bodega Central · Cuatro vendedores de ruta</p>
        <CardTitle>Quellón · Últimos tres meses cerrados</CardTitle></div>
      <div className="flex rounded-lg bg-muted p-1">
        {[true,false].map(v=><Button key={String(v)} variant={v===gross?"default":"ghost"} size="sm" aria-pressed={gross===v} onClick={()=>setGross(v)}>{v?"Bruto":"Neto"}</Button>)}
      </div>
    </CardHeader>
    <CardContent className="space-y-3">
      {failed?<div role="alert">No se pudo consultar Quellón. <Button variant="outline" onClick={()=>reload(n=>n+1)}>Reintentar</Button></div>:
       !months.length?<p role="status">Consultando meses conciliados…</p>:null}
      <div className="grid gap-3 md:grid-cols-3">{months.map((m,i)=>{
        const amount=m[metric], prior=months[i-1]?.[metric]
        const change=amount!=null&&prior!=null&&prior>0?(amount/prior-1)*100:null
        return <article key={m.month} className="rounded-xl border bg-muted/20 p-4">
          <div className="flex items-center justify-between gap-2">
            <h3 className="font-medium capitalize">{monthName.format(new Date(m.month+"-01T00:00:00Z"))}</h3>
            {change!=null&&<span className={change<0?"text-sm text-destructive":"text-sm text-emerald-600"}>{change>0?"+":""}{change.toLocaleString("es-CL",{maximumFractionDigits:1})}%</span>}
          </div>
          {m.closed!==m.expected?<p className="mt-3 text-sm">Carga parcial · {m.closed}/{m.expected} días conciliados</p>:<>
          <p className="mt-2 text-2xl font-bold tabular-nums">{amount==null?"Sin monto":pesos.format(amount)}</p>
          <div className="my-3 h-1.5 overflow-hidden rounded-full bg-muted" aria-hidden="true"><div className="h-full rounded-full bg-primary" style={{width:Math.max(0,(amount??0)/peak)*100+"%"}}/></div>
          <strong className="text-sm">{m.buyers} clientes con compra</strong>
          {m.retained!=null&&<p className="mt-1 text-xs leading-5 text-muted-foreground">{m.retained} repitieron · {m.left} dejaron de comprar este mes · {m.added} compraron sin compra el mes anterior</p>}
          {Object.entries(m.sectors??{}).map(([label,row])=><p className="mt-2 text-xs" key={label}>{label} · {row.buyers} clientes · {row[metric]==null?"Sin monto":pesos.format(row[metric]!)}</p>)}
          {m.losses&&<details className="mt-3 text-sm"><summary className="cursor-pointer">Caídas frente al mes anterior</summary>
            {m.losses.filter(l=>(l[metric]??0)>0).sort((a,b)=>(b[metric]??0)-(a[metric]??0)).map(l=><div key={l.id} className="border-b py-2">
              <strong>{l.name}</strong> · {pesos.format(-l[metric]!)}
              <p className="text-xs">{l.sector} · {l.route||"Sin ruta"} · {l.stopped?"Sin compra":"Compró menos en monto"}</p>
            </div>)}
          </details>}
          </>}
        </article>
      })}</div>
      <p className="text-xs leading-5 text-muted-foreground">Comuna actual en Bsale. Sector según el rutero activo o ciudad de Bsale. Las caídas se calculan sobre compradores del mes anterior. Montos después de notas de crédito por fecha de emisión. Solo se comparan meses consecutivos conciliados. Los clientes se cuentan por boletas y facturas.</p>
    </CardContent>
  </Card>
}

export default function SalesManagement(){
  const [tab,setTab]=useState("Resumen")
  useEffect(()=>{
    const requested=new URLSearchParams(window.location.search).get("tab")
    if(requested==="verificacion")setTab("Verificación")
    if(requested==="coberturas")setTab("Coberturas")
  },[])
  function open(next:string){
    const url=new URL(window.location.href)
    if(next==="Verificación")url.searchParams.set("tab","verificacion")
    else if(next==="Coberturas")url.searchParams.set("tab","coberturas")
    else url.searchParams.delete("tab")
    window.history.replaceState(window.history.state,"",url)
    setTab(next)
  }
  const {meState,staff}=useAuthMe()
  const permitted=meState==="ok"&&(staff?.management_access===true||staff?.is_owner===true)
  const [state,setState]=useState<State|null>(null)
  const [error,setError]=useState("")
  const [loading,setLoading]=useState(false)
  const [saving,setSaving]=useState<string|null>(null)
  const [choices,setChoices]=useState<Record<string,string>>({})
  const [filter,setFilter]=useState("")
  const [seller,setSeller]=useState("")
  const [candidates,setCandidates]=useState<Candidates|null>(null)
  const visible=candidates?.items.filter(c=>(!seller||c.codes.includes(seller))&&
    [c.name,c.city,c.id].join(" ").toLowerCase().includes(filter.trim().toLowerCase()))??[]
  const action=useRef(false)
  async function review(){
    if(action.current||!state?.can_assign)return
    action.current=true;setSaving("review");setError("");setCandidates(null)
    try{setCandidates(await request<Candidates>("/candidates"))}
    catch(e){setError(e instanceof Error?e.message:"No se pudo cargar la lista.")}
    finally{action.current=false;setSaving(null)}
  }
  async function setCycle(value:string){
    if(action.current||!state?.can_assign||!state.achao)return
    if(value&&new Date(value+"T12:00:00Z").getUTCDay()!==4){
      setError("Selecciona un jueves de visita a Achao y Curaco de Vélez.");return
    }
    if(!window.confirm(value?"¿Programar ambos sectores cada 14 días tomando como referencia el "+value+"?":"¿Volver al calendario semanal de ambos sectores?"))return
    action.current=true;setSaving("cycle");setError("")
    try{setState(await request<State>("/achao",{method:"PUT",body:JSON.stringify({revision:state.achao.revision,anchor_day:value||null})}))}
    catch(e){setError(e instanceof Error?e.message:"No se confirmó el cambio.")}
    finally{action.current=false;setSaving(null)}
  }
  const load=useCallback(async()=>{
    setLoading(true);setError("");setCandidates(null)
    try{setState(await request("/today"));setChoices({})}
    catch(e){setState(null);setError(e instanceof Error?e.message:"No se pudo cargar el equipo.")}
    finally{setLoading(false)}
  },[])
  useEffect(()=>{if(permitted)void load();else setState(null)},[permitted,load])
  async function save(row:SellerRow){
    if(!state?.can_assign||action.current)return
    const next=choices[row.code]
    if(next===undefined)return
    const newId=next===""?null:Number(next)
    if(newId===row.user_id)return
    if(!window.confirm("¿Confirmas la vinculación de "+row.name+"? La cuenta tendrá acceso a la cartera de este vendedor."))return
    action.current=true;setSaving(row.code);setError("")
    try{setState(await request("/links/"+encodeURIComponent(row.code),{method:"PATCH",body:JSON.stringify({user_id:newId,expected_user_id:row.user_id})}));setChoices({})}
    catch(e){setState(null);setError(e instanceof Error?e.message:"No se pudo guardar. Actualiza la pantalla.")}
    finally{action.current=false;setSaving(null)}
  }
  if(meState==="loading")return <p className="p-4 text-sm text-muted-foreground">Verificando acceso…</p>
  if(!permitted)return <p className="p-4">Acceso restringido a gerencia.</p>
  return <div className="mx-auto max-w-6xl space-y-5 pb-8">
    <header className="flex flex-wrap items-start justify-between gap-3"><div><p className="flex items-center gap-2 text-xs uppercase tracking-wide text-muted-foreground"><Users className="size-4"/> Ventas en Ruta · Bodega Central</p><h1 className="text-2xl font-semibold">Gestión de vendedores</h1><p className="text-sm text-muted-foreground">{state?.date} · Bodega Central</p></div>{(tab!=="Coberturas"||!state?.can_assign)&&<Button variant="outline" size="sm" disabled={loading||!!saving} onClick={()=>void load()}><RefreshCw className={"mr-2 size-4 "+(loading?"animate-spin":"")}/>Actualizar</Button>}</header>
    {state?.can_assign&&<nav className="flex overflow-x-auto gap-5 border-b" aria-label="Gestión comercial">
      {["Resumen","Por recuperar","Oportunidades","Equipo y rutas","Coberturas","Cartera","Verificación","Pendientes","Estrategias","Foco semanal","Configuración"].map(t=><button key={t} aria-current={(tab===t||tab==="Cambios"&&t==="Cartera")?"page":undefined} disabled={!!saving} className={"whitespace-nowrap text-sm font-medium pb-3 border-b-2 "+((tab===t||tab==="Cambios"&&t==="Cartera")?"border-rose-700 text-rose-600":"border-transparent text-muted-foreground")} onClick={()=>open(t)}>{t}</button>)}
    </nav>}
    {error?<p role="alert" className="rounded-lg border border-destructive/30 bg-destructive/10 p-3 text-sm text-destructive">{error}</p>:null}
    {loading&&!state?<p className="text-sm text-muted-foreground">Consultando…</p>:null}
    {state?<>
    {state.can_assign&&tab==="Resumen"&&!loading&&<Overview sellers={state.items} open={open}/>}
    {state.can_assign&&<CoverageBoard active={tab==="Coberturas"} sellers={state.items} today={state.date} read={request}/>}
    {state.can_assign&&tab==="Oportunidades"&&<OpportunityBoard sellers={state.items} read={request}/>}
    {state.can_assign&&tab==="Por recuperar"&&!loading&&<RecoveryBoard sellers={state.items}/>}
    {(!state.can_assign||tab==="Equipo y rutas")&&<div className="grid grid-cols-2 gap-3 md:grid-cols-4">
      {[[ "Vendedores",state.items.length],["Vinculados",state.items.filter(r=>r.user_id!=null).length],["Jornadas iniciadas",state.items.filter(r=>r.journey_id!=null).length],["Clientes programados",state.items.reduce((n,r)=>n+r.planned,0)]].map(([label,value])=><Card key={label}><CardContent className="p-4"><p className="text-xs text-muted-foreground">{label}</p><p className="mt-1 text-2xl font-semibold tabular-nums">{value}</p></CardContent></Card>)}
    </div>}
    {state.can_assign&&(tab==="Cartera"||tab==="Cambios")&&<Portfolio key={tab} inbox={tab==="Cambios"} sellers={state.items}>{!loading&&<QuellonPanel date={state.date}/>}</Portfolio>}
    {state.can_assign&&tab==="Verificación"&&!loading&&<ContactInbox view="phones" openChanges={()=>open("Cambios")}/>}
    {state.can_assign&&tab==="Estrategias"&&<a className="inline-block text-sm font-semibold underline" href="/distribuidora/maestro-logistico?tab=comercial">Clasificar productos en el maestro logístico</a>}
    {state.can_assign&&tab==="Pendientes"&&<DiscountRequests/>}
    {state.can_assign&&tab==="Estrategias"&&<StrategyEditor plans={<PlanEditor sellers={state.items}/>} day={state.date} sellers={state.items}/>}
    {state.can_assign&&tab==="Foco semanal"&&<FocusEditor day={state.date}/>}
    {state.can_assign&&tab==="Equipo y rutas"&&<OrderPanel sellers={state.items}/>}
    {state.can_assign&&tab==="Configuración"&&<>
    <div className="rounded-xl border bg-muted/20 p-4 text-sm text-muted-foreground">Usa el rutero existente de Bodega Central (empresa 3). Solo OWNER puede vincular cuentas activas con perfil Vendedor, PWA, empresa 3 y oficina 1. No asignes una cartera por coincidencia de nombre. Las marcas de atención son declaraciones simples; no equivalen a ventas Bsale. No utilizar ambas aplicaciones en paralelo.</div>
    <div className="grid gap-4 lg:grid-cols-2">
      <Card><CardHeader><CardTitle>Erick · Achao y Curaco de Vélez</CardTitle></CardHeader>
      <CardContent className="space-y-3 text-sm">
        {state.achao?<><p>{state.achao.anchor_day?"Cada 14 días desde el jueves "+state.achao.anchor_day:"Quincena pendiente. Sigue vigente el rutero semanal."}</p>
        <form key={state.achao.revision} className="flex flex-wrap items-end gap-2" onSubmit={e=>{e.preventDefault();void setCycle(String(new FormData(e.currentTarget).get("day")||""))}}>
          <label>Jueves de visita confirmado<input className="mt-1 block rounded-md border bg-background p-2" type="date" name="day" required defaultValue={state.achao.anchor_day||""}/></label>
          <Button disabled={loading||!!saving} type="submit">Guardar quincena</Button>
          {state.achao.anchor_day&&<Button disabled={loading||!!saving} type="button" variant="outline" onClick={()=>void setCycle("")}>Volver a semanal</Button>}
        </form><p className="text-muted-foreground">Dalcahue conserva su día. Las jornadas iniciadas mantienen su agenda.</p></>:<p>Configuración pendiente de migración 073.</p>}
      </CardContent></Card>
      <Card><CardHeader><CardTitle>Compradores fuera del rutero</CardTitle></CardHeader>
      <CardContent className="space-y-3 text-sm"><p>Últimos 90 días cerrados · Ventas disponibles de los cuatro vendedores. Los resultados pueden cambiar mientras se recupera el histórico.</p>
        <Button disabled={loading||!!saving} onClick={()=>void review()}>{saving==="review"?"Consultando…":"Revisar sugerencias"}</Button>
        {candidates&&<p>{candidates.items.length} para revisar · {candidates.start} al {candidates.end}</p>}
      </CardContent></Card>
    </div></>}
    {state.can_assign&&tab==="Configuración"&&candidates&&candidates.items.length>0&&<Card><CardHeader><CardTitle>Posibles incorporaciones</CardTitle></CardHeader>
      <CardContent><p className="mb-3 text-sm">Revisa el sector y el día en Rutero vendedores. Esta lista no cambia asignaciones.</p>
        <div className="mb-4 flex flex-wrap items-center gap-2">
          <input className="min-w-0 flex-1 rounded-md border bg-background p-2 text-sm" type="search" placeholder="Cliente, ciudad o ID" aria-label="Filtrar sugerencias" value={filter} onChange={e=>setFilter(e.target.value)}/>
          <select className="rounded-md border bg-background p-2 text-sm" aria-label="Vendedor de ruta" value={seller} onChange={e=>setSeller(e.target.value)}>
            <option value="">Todos los vendedores</option>{state.items.map(r=><option key={r.code} value={r.code}>{r.name}</option>)}
          </select>
          <span role="status" className="text-sm text-muted-foreground">{visible.length} de {candidates.items.length}</span>
        </div>
        <div className="max-h-96 overflow-auto"><table className="w-full text-left text-sm"><thead><tr><th>Cliente</th><th>Ciudad</th><th>Última compra</th><th>Documentos</th><th>Vendedor de ruta</th></tr></thead>
        <tbody>{visible.map(c=><tr key={c.id} className="border-t"><td className="py-2">{c.name} · #{c.id}{c.inactive?" · Inactivo":""}</td><td>{c.city||"—"}</td><td>{c.last_sale}</td><td>{c.purchases}</td><td>{c.codes.map(code=>state.items.find(r=>r.code===code)?.name||code).join(" / ")}</td></tr>)}</tbody></table></div>
      </CardContent></Card>}
    {(!state.can_assign||tab==="Equipo y rutas")&&<Card><CardHeader><CardTitle className="flex items-center gap-2"><CalendarDays className="size-4"/> Jornada {state.date}</CardTitle></CardHeader><CardContent className="overflow-x-auto"><table className="w-full min-w-[720px] text-sm"><thead><tr className="border-b text-left text-muted-foreground"><th className="p-2">Vendedor</th><th className="p-2">Cuenta vinculada</th><th className="p-2">Agenda</th><th className="p-2">Inicio</th><th className="p-2">Atención</th><th className="p-2">Vinculación</th></tr></thead><tbody>
      {state.items.map(row=><tr key={row.code} className="border-b last:border-0"><td className="p-3 font-medium">{row.name}<span className="block text-xs text-muted-foreground">{row.code}</span></td><td className="p-3">{row.user_name||"Sin vincular"}</td><td className="p-3 tabular-nums">{row.planned}</td><td className="p-3">{row.started_at?<Badge variant="outline" className="text-emerald-600">{new Date(row.started_at).toLocaleTimeString("es-CL",{timeZone:"America/Santiago",hour:"2-digit",minute:"2-digit"})}</Badge>:<span className="text-muted-foreground">Sin iniciar</span>}{row.legacy_activity?<p className="text-xs text-amber-600">Actividad en app anterior</p>:null}</td><td className="p-3">{row.calls!==undefined&&<p className="text-xs">Llamadas opcionales hoy · {row.reached} contactos de {row.calls} intentos</p>}{row.attention_progress?<div className="text-xs"><p>Visitados: {row.attention_progress.visited} · No visitados: {row.attention_progress.not_visited}</p><p>Contactados: {row.attention_progress.contacted} · No contactados: {row.attention_progress.not_contacted}</p><p>Sin marcar: {row.attention_progress.pending}</p></div>:<span className="text-muted-foreground">—</span>}</td><td className="p-3">{state.can_assign?<div className="flex items-center gap-2"><select aria-label={"Vincular "+row.name} className="max-w-[210px] rounded-md border bg-background p-2 text-sm" disabled={loading||!!saving||!!row.journey_id} value={choices[row.code]??String(row.user_id??"")} onChange={e=>setChoices(old=>({...old,[row.code]:e.target.value}))}><option value="">Sin vincular</option>{row.user_id!=null&&!state.eligible_users.some(u=>u.id===row.user_id)?<option value={String(row.user_id)}>{row.user_name||"Cuenta no elegible"}</option>:null}{state.eligible_users.map(u=><option key={u.id} value={String(u.id)} disabled={state.items.some(r=>r.code!==row.code&&r.user_id===u.id)}>{u.name} (#{u.id})</option>)}</select><Button size="sm" disabled={loading||!!saving||!!row.journey_id||choices[row.code]===undefined||choices[row.code]===String(row.user_id??"")} onClick={()=>void save(row)}>{saving===row.code?"Guardando…":"Guardar"}</Button></div>:<span className="text-xs text-muted-foreground">Solo OWNER</span>}</td></tr>)}
      {!state.items.length?<tr><td colSpan={6} className="p-5 text-muted-foreground">No hay vendedores activos en el maestro anterior.</td></tr>:null}
    </tbody></table></CardContent></Card>}</>:null}
  </div>
}
