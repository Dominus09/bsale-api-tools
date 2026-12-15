"use client"

import { useCallback, useEffect, useRef, useState } from "react"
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

export default function SalesManagement(){
  const {meState,staff}=useAuthMe()
  const permitted=meState==="ok"&&(staff?.management_access===true||staff?.is_owner===true)
  const [state,setState]=useState<State|null>(null)
  const [error,setError]=useState("")
  const [loading,setLoading]=useState(false)
  const [saving,setSaving]=useState<string|null>(null)
  const [choices,setChoices]=useState<Record<string,string>>({})
  const [candidates,setCandidates]=useState<Candidates|null>(null)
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
    setLoading(true);setError("")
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
    <header className="flex flex-wrap items-start justify-between gap-3"><div><p className="flex items-center gap-2 text-xs uppercase tracking-wide text-muted-foreground"><Users className="size-4"/> Ventas en Ruta · Piloto Vendedores</p><h1 className="text-2xl font-semibold">Gestión vendedores PWA</h1><p className="text-sm text-muted-foreground">Vinculación de cuentas, agenda diaria e inicio confirmado en terreno.</p></div><Button variant="outline" size="sm" disabled={loading||!!saving} onClick={()=>void load()}><RefreshCw className={"mr-2 size-4 "+(loading?"animate-spin":"")}/>Actualizar</Button></header>
    <div className="rounded-xl border bg-muted/20 p-4 text-sm text-muted-foreground">Usa el rutero existente de Bodega Central (empresa 3). Solo OWNER puede vincular cuentas activas con perfil Vendedor, PWA, empresa 3 y oficina 1. No asignes una cartera por coincidencia de nombre. Las marcas de atención son declaraciones simples; no equivalen a ventas Bsale. No utilizar ambas aplicaciones en paralelo.</div>
    {error?<p role="alert" className="rounded-lg border border-destructive/30 bg-destructive/10 p-3 text-sm text-destructive">{error}</p>:null}
    {loading&&!state?<p className="text-sm text-muted-foreground">Consultando…</p>:null}
    {state?<><div className="grid grid-cols-2 gap-3 md:grid-cols-4">
      {[[ "Vendedores",state.items.length],["Vinculados",state.items.filter(r=>r.user_id!=null).length],["Jornadas iniciadas",state.items.filter(r=>r.journey_id!=null).length],["Clientes programados",state.items.reduce((n,r)=>n+r.planned,0)]].map(([label,value])=><Card key={label}><CardContent className="p-4"><p className="text-xs text-muted-foreground">{label}</p><p className="mt-1 text-2xl font-semibold tabular-nums">{value}</p></CardContent></Card>)}
    </div>
    {state.can_assign&&<div className="grid gap-4 lg:grid-cols-2">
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
    </div>}
    {state.can_assign&&candidates&&candidates.items.length>0&&<Card><CardHeader><CardTitle>Posibles incorporaciones</CardTitle></CardHeader>
      <CardContent><p className="mb-3 text-sm">Revisa el sector y el día en Rutero vendedores. Esta lista no cambia asignaciones.</p>
        <div className="max-h-96 overflow-auto"><table className="w-full text-left text-sm"><thead><tr><th>Cliente</th><th>Ciudad</th><th>Última compra</th><th>Documentos</th><th>Vendedor de ruta</th></tr></thead>
        <tbody>{candidates.items.map(c=><tr key={c.id} className="border-t"><td className="py-2">{c.name} · #{c.id}{c.inactive?" · Inactivo":""}</td><td>{c.city||"—"}</td><td>{c.last_sale}</td><td>{c.purchases}</td><td>{c.codes.map(code=>state.items.find(r=>r.code===code)?.name||code).join(" / ")}</td></tr>)}</tbody></table></div>
      </CardContent></Card>}
    <Card><CardHeader><CardTitle className="flex items-center gap-2"><CalendarDays className="size-4"/> Jornada {state.date}</CardTitle></CardHeader><CardContent className="overflow-x-auto"><table className="w-full min-w-[720px] text-sm"><thead><tr className="border-b text-left text-muted-foreground"><th className="p-2">Vendedor</th><th className="p-2">Cuenta vinculada</th><th className="p-2">Agenda</th><th className="p-2">Inicio</th><th className="p-2">Atención</th><th className="p-2">Vinculación</th></tr></thead><tbody>
      {state.items.map(row=><tr key={row.code} className="border-b last:border-0"><td className="p-3 font-medium">{row.name}<span className="block text-xs text-muted-foreground">{row.code}</span></td><td className="p-3">{row.user_name||"Sin vincular"}</td><td className="p-3 tabular-nums">{row.planned}</td><td className="p-3">{row.started_at?<Badge variant="outline" className="text-emerald-600">{new Date(row.started_at).toLocaleTimeString("es-CL",{timeZone:"America/Santiago",hour:"2-digit",minute:"2-digit"})}</Badge>:<span className="text-muted-foreground">Sin iniciar</span>}{row.legacy_activity?<p className="text-xs text-amber-600">Actividad en app anterior</p>:null}</td><td className="p-3">{row.calls!==undefined&&<p className="text-xs">Llamadas opcionales hoy · {row.reached} contactos de {row.calls} intentos</p>}{row.attention_progress?<div className="text-xs"><p>Visitados: {row.attention_progress.visited} · No visitados: {row.attention_progress.not_visited}</p><p>Contactados: {row.attention_progress.contacted} · No contactados: {row.attention_progress.not_contacted}</p><p>Sin marcar: {row.attention_progress.pending}</p></div>:<span className="text-muted-foreground">—</span>}</td><td className="p-3">{state.can_assign?<div className="flex items-center gap-2"><select aria-label={"Vincular "+row.name} className="max-w-[210px] rounded-md border bg-background p-2 text-sm" disabled={loading||!!saving||!!row.journey_id} value={choices[row.code]??String(row.user_id??"")} onChange={e=>setChoices(old=>({...old,[row.code]:e.target.value}))}><option value="">Sin vincular</option>{row.user_id!=null&&!state.eligible_users.some(u=>u.id===row.user_id)?<option value={String(row.user_id)}>{row.user_name||"Cuenta no elegible"}</option>:null}{state.eligible_users.map(u=><option key={u.id} value={String(u.id)} disabled={state.items.some(r=>r.code!==row.code&&r.user_id===u.id)}>{u.name} (#{u.id})</option>)}</select><Button size="sm" disabled={loading||!!saving||!!row.journey_id||choices[row.code]===undefined||choices[row.code]===String(row.user_id??"")} onClick={()=>void save(row)}>{saving===row.code?"Guardando…":"Guardar"}</Button></div>:<span className="text-xs text-muted-foreground">Solo OWNER</span>}</td></tr>)}
      {!state.items.length?<tr><td colSpan={6} className="p-5 text-muted-foreground">No hay vendedores activos en el maestro anterior.</td></tr>:null}
    </tbody></table></CardContent></Card></>:null}
  </div>
}
