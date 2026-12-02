"use client"

import { useCallback, useEffect, useRef, useState } from "react"
import { CalendarDays, RefreshCw, Users } from "lucide-react"
import { Button } from "@/components/ui/button"
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card"
import { Badge } from "@/components/ui/badge"
import { getApiBaseUrl } from "@/lib/api-base"
import { getAuthHeaders } from "@/lib/api"
import { useAuthMe } from "@/lib/use-auth-me"

type Progress={managed:number;pending:number;field:number;field_validated:number;telephone:number;review:number;order_declared:number;no_order:number;unavailable:number;closed_at:string|null;pending_reason:string|null}
type SellerRow={code:string;name:string;user_id:number|null;user_name:string|null;journey_id:number|null;started_at:string|null;planned:number;legacy_activity:boolean;progress?:Progress|null}
type State={date:string;items:SellerRow[];eligible_users:{id:number;name:string}[];can_assign:boolean;visits_enabled?:boolean}
type Detail={journey_id:number;date:string;seller_code:string;progress:Progress;items:{client_bsale_id:number;display_name:string;attention_type:string;visit:null|{result:string;reason:string|null;observations:string|null;location_status:string;location_reason:string|null;location_note:string|null;distance_m:number|null;gps_accuracy_m:number|null;has_photo:boolean;recorded_at:string}}[]}
const resultLabels:Record<string,string>={order_declared:"Pedido declarado",no_order:"Sin pedido",unavailable:"No disponible"}
const base="/distribuidora/sales-management"
async function request(path:string,init?:RequestInit):Promise<State>{
  const response=await fetch(getApiBaseUrl()+base+path,{...init,headers:{...getAuthHeaders(),"Content-Type":"application/json"},cache:"no-store"})
  const body=await response.json().catch(()=>null)
  if(!response.ok)throw new Error(typeof body?.detail==="string"?body.detail:"Error HTTP "+response.status)
  return body as State
}

export default function SalesManagement(){
  const {meState,staff}=useAuthMe()
  const permitted=meState==="ok"&&(staff?.management_access===true||staff?.is_owner===true)
  const [state,setState]=useState<State|null>(null)
  const [error,setError]=useState("")
  const [loading,setLoading]=useState(false)
  const [saving,setSaving]=useState<string|null>(null)
  const [choices,setChoices]=useState<Record<string,string>>({})
  const action=useRef(false)
  const [detail,setDetail]=useState<Detail|null>(null)
  const [detailBusy,setDetailBusy]=useState(false)
  const [photo,setPhoto]=useState<{url:string;client:string}|null>(null)
  const photoVersion=useRef(0)
  const [photoBusy,setPhotoBusy]=useState(false)
  useEffect(()=>()=>{if(photo)URL.revokeObjectURL(photo.url)},[photo])
  function clearPhoto(){
    photoVersion.current++;setPhoto(null);setPhotoBusy(false)
  }
  async function openDetail(id:number){
    setDetailBusy(true);setDetail(null);clearPhoto();setError("")
    try{
      const r=await fetch(getApiBaseUrl()+base+"/journeys/"+id,{headers:getAuthHeaders(),cache:"no-store"})
      if(!r.ok)throw new Error("No se pudo consultar el detalle.")
      setDetail(await r.json() as Detail)
    }catch(e){setError(e instanceof Error?e.message:"No se pudo consultar el detalle.")}
    finally{setDetailBusy(false)}
  }
  async function openPhoto(id:number,client:number,name:string){
    const version=++photoVersion.current
    setPhoto(null);setError("");setPhotoBusy(true)
    try{
      const r=await fetch(getApiBaseUrl()+base+"/journeys/"+id+"/clients/"+client+"/photo",{headers:getAuthHeaders(),cache:"no-store"})
      if(!r.ok)throw new Error("No se pudo recuperar la fotografía.")
      const blob=await r.blob()
      if(version===photoVersion.current)setPhoto({url:URL.createObjectURL(blob),client:name})
    }catch(e){if(version===photoVersion.current)setError(e instanceof Error?e.message:"No se pudo recuperar la fotografía.")}
    finally{if(version===photoVersion.current)setPhotoBusy(false)}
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
    <div className="rounded-xl border bg-muted/20 p-4 text-sm text-muted-foreground">Usa el rutero existente de Bodega Central (empresa 3). Solo OWNER puede vincular cuentas activas con perfil Vendedor, PWA, empresa 3 y oficina 1. No asignes una cartera por coincidencia de nombre. Pedidos declarados no son ventas confirmadas en Bsale. El piloto online no debe utilizarse junto con la app anterior.</div>
    {error?<p role="alert" className="rounded-lg border border-destructive/30 bg-destructive/10 p-3 text-sm text-destructive">{error}</p>:null}
    {loading&&!state?<p className="text-sm text-muted-foreground">Consultando…</p>:null}
    {state?<><div className="grid grid-cols-2 gap-3 md:grid-cols-4">
      {[[ "Vendedores",state.items.length],["Vinculados",state.items.filter(r=>r.user_id!=null).length],["Jornadas iniciadas",state.items.filter(r=>r.journey_id!=null).length],["Clientes programados",state.items.reduce((n,r)=>n+r.planned,0)]].map(([label,value])=><Card key={label}><CardContent className="p-4"><p className="text-xs text-muted-foreground">{label}</p><p className="mt-1 text-2xl font-semibold tabular-nums">{value}</p></CardContent></Card>)}
    </div>
    <Card><CardHeader><CardTitle className="flex items-center gap-2"><CalendarDays className="size-4"/> Jornada {state.date}</CardTitle></CardHeader><CardContent className="overflow-x-auto"><table className="w-full min-w-[720px] text-sm"><thead><tr className="border-b text-left text-muted-foreground"><th className="p-2">Vendedor</th><th className="p-2">Cuenta vinculada</th><th className="p-2">Agenda</th><th className="p-2">Inicio</th><th className="p-2">Gestiones</th><th className="p-2">Vinculación</th></tr></thead><tbody>
      {state.items.map(row=><tr key={row.code} className="border-b last:border-0"><td className="p-3 font-medium">{row.name}<span className="block text-xs text-muted-foreground">{row.code}</span></td><td className="p-3">{row.user_name||"Sin vincular"}</td><td className="p-3 tabular-nums">{row.planned}</td><td className="p-3">{row.started_at?<Badge variant="outline" className="text-emerald-600">{new Date(row.started_at).toLocaleTimeString("es-CL",{timeZone:"America/Santiago",hour:"2-digit",minute:"2-digit"})}</Badge>:<span className="text-muted-foreground">Sin iniciar</span>}{row.legacy_activity?<p className="text-xs text-amber-600">Actividad en app anterior</p>:null}</td><td className="p-3">{row.progress?<div className="space-y-1"><p>{row.progress.managed}/{row.planned} · {row.progress.order_declared} pedidos</p><p className="text-xs text-muted-foreground">{row.progress.review} GPS por revisar · {row.progress.closed_at?"Cerrada":"Abierta"}</p>{row.journey_id!=null?<Button variant="outline" size="sm" disabled={detailBusy} onClick={()=>void openDetail(row.journey_id!)}>Detalle</Button>:null}</div>:<span className="text-muted-foreground">—</span>}</td><td className="p-3">{state.can_assign?<div className="flex items-center gap-2"><select aria-label={"Vincular "+row.name} className="max-w-[210px] rounded-md border bg-background p-2 text-sm" disabled={loading||!!saving||!!row.journey_id} value={choices[row.code]??String(row.user_id??"")} onChange={e=>setChoices(old=>({...old,[row.code]:e.target.value}))}><option value="">Sin vincular</option>{row.user_id!=null&&!state.eligible_users.some(u=>u.id===row.user_id)?<option value={String(row.user_id)}>{row.user_name||"Cuenta no elegible"}</option>:null}{state.eligible_users.map(u=><option key={u.id} value={String(u.id)} disabled={state.items.some(r=>r.code!==row.code&&r.user_id===u.id)}>{u.name} (#{u.id})</option>)}</select><Button size="sm" disabled={loading||!!saving||!!row.journey_id||choices[row.code]===undefined||choices[row.code]===String(row.user_id??"")} onClick={()=>void save(row)}>{saving===row.code?"Guardando…":"Guardar"}</Button></div>:<span className="text-xs text-muted-foreground">Solo OWNER</span>}</td></tr>)}
      {!state.items.length?<tr><td colSpan={6} className="p-5 text-muted-foreground">No hay vendedores activos en el maestro anterior.</td></tr>:null}
    </tbody></table></CardContent></Card></>:null}
    {detail?<Card><CardHeader><CardTitle>Detalle {detail.seller_code} · {detail.date}</CardTitle></CardHeader><CardContent className="space-y-3">
      <p className="text-sm text-muted-foreground">{detail.progress.managed} gestionados · {detail.progress.pending} pendientes · {detail.progress.field_validated} GPS validados · {detail.progress.telephone} telefónicos</p>
      {detail.progress.pending_reason?<p className="text-sm">Motivo de pendientes: {detail.progress.pending_reason}</p>:null}
      <Button variant="outline" size="sm" onClick={()=>{setDetail(null);clearPhoto()}}>Cerrar detalle</Button>
      {photoBusy?<p className="text-sm text-muted-foreground">Consultando evidencia…</p>:null}
      {photo?<div className="space-y-2"><p className="text-sm font-medium">Evidencia: {photo.client}</p><img src={photo.url} alt={"Fotografía de "+photo.client} className="max-h-80 max-w-full rounded-md"/><Button variant="outline" size="sm" onClick={clearPhoto}>Cerrar foto</Button></div>:null}
      <div className="overflow-x-auto"><table className="w-full min-w-[700px] text-sm"><thead><tr className="border-b text-left"><th className="p-2">Cliente</th><th className="p-2">Resultado</th><th className="p-2">GPS / observación</th><th className="p-2">Evidencia</th></tr></thead><tbody>{detail.items.map(item=><tr key={item.client_bsale_id} className="border-b"><td className="p-2">{item.display_name}<p className="text-xs text-muted-foreground">{item.attention_type}</p></td><td className="p-2">{item.visit?resultLabels[item.visit.result]||item.visit.result:"Pendiente"}{item.visit?.reason?<p className="text-xs">{item.visit.reason}</p>:null}</td><td className="p-2">{item.visit?<><p>{item.visit.location_status==="review"?"Requiere revisión":item.visit.location_status==="validated"?"Validado":"No requiere GPS"}{item.visit.distance_m!=null?` · ${Math.round(item.visit.distance_m)} m`:""}</p>{item.visit.location_note?<p className="text-xs">{item.visit.location_note}</p>:null}{item.visit.observations?<p className="text-xs">{item.visit.observations}</p>:null}</>:null}</td><td className="p-2">{item.visit?.has_photo?<Button variant="outline" size="sm" disabled={photoBusy} onClick={()=>void openPhoto(detail.journey_id,item.client_bsale_id,item.display_name)}>Ver foto</Button>:null}</td></tr>)}</tbody></table></div>
    </CardContent></Card>:null}
  </div>
}
