"use client"

import { useEffect, useRef, useState } from "react"
import {SalesMap} from "@/components/sales-map"
import {clp,Commercial,Catalog,OrderCard,useOrders,whatsapp} from "@/components/sales-dashboard"
import "./sales.css"
import { getRouteSummary,type RouteSummary,getSalesToday, startSalesToday, markSalesAttention, type SalesToday, type SalesAgendaClient, type SalesAttentionStatus } from "@/lib/api"
import { SalesCallList } from "@/components/sales-calls"
import { SalesClientTools, SalesProfile } from "@/components/sales-client-tools"
import { setActiveModuleId } from "@/lib/modules"
import { buildAddressSearchUrl, buildGoogleMapsNavigation } from "@/lib/navigation"

function localTime(value: string) {
  return new Date(value).toLocaleTimeString("es-CL", {timeZone:"America/Santiago",hour:"2-digit",minute:"2-digit"})
}

export default function VendedoresPage() {
  const [data,setData] = useState<SalesToday | null>(null)
  const [loading,setLoading] = useState(true)
  const [busy,setBusy] = useState(false)
  const [error,setError] = useState("")
  const [revision,setRevision] = useState(0)
  const [search,setSearch] = useState("")
  const [online,setOnline] = useState(true)
  const starting = useRef(false)
  const [view,setView]=useState<"home"|"agenda"|"clients"|"calls"|"results"|"recover"|"catalog"|"focus"|"offers">("home")
  const [profileId,setProfileId]=useState<number|null>(null)
  const version=useRef(0)

  useEffect(() => {
    function sync() { setOnline(navigator.onLine); if(navigator.onLine) setRevision(v=>v+1) }
    setOnline(navigator.onLine)
    window.addEventListener("online",sync)
    window.addEventListener("offline",sync)
    return () => { window.removeEventListener("online",sync); window.removeEventListener("offline",sync) }
  },[])

  useEffect(() => {
    const controller=new AbortController()
    const readVersion=++version.current
    setLoading(true);setError("");setData(null)
    if(!online) {setLoading(false);return}
    void getSalesToday(controller.signal).then(value=>{
      if(!controller.signal.aborted&&readVersion===version.current){setData(value);setActiveModuleId("vendedores")}
    }).catch(e=>{if(!controller.signal.aborted&&readVersion===version.current)setError(e instanceof Error?e.message:"No se pudo consultar la agenda.")})
      .finally(()=>{if(!controller.signal.aborted&&readVersion===version.current)setLoading(false)})
    return ()=>controller.abort()
  },[revision,online])

  async function start() {
    if(!data?.can_start||starting.current||!online) return
    if(!window.confirm("¿Iniciar tu jornada comercial con esta agenda? No utilices la aplicación anterior en paralelo."))return
    starting.current=true;setBusy(true);setError("")
    try{setData(await startSalesToday(data.date))}
    catch(e){setData(null);setError(e instanceof Error?e.message:"Inicio no confirmado. Actualiza antes de reintentar.")}
    finally{starting.current=false;setBusy(false)}
  }

  async function mark(c:SalesAgendaClient,status:SalesAttentionStatus,details?:{reason:string;note:string}){
    if(!data?.journey||starting.current||!online||(!details&&c.attention?.status===status))return
    starting.current=true;setBusy(true);setError("")
    try{
      const next=await markSalesAttention(data.journey.id,c.client_bsale_id,data.date,status,c.attention?.status??null,details)
      version.current++;setData(next);setLoading(false)
    }catch(e){setError((e instanceof Error?e.message:"No se confirmó el cambio.")+" Actualiza la agenda antes de reintentar.")}
    finally{starting.current=false;setBusy(false)}
  }
  const [summary,setSummary]=useState<RouteSummary|null>(null)
  useEffect(()=>{
    setSummary(null)
    if(view!=="agenda"||!data?.seller)return
    const controller=new AbortController()
    void getRouteSummary(controller.signal).then(s=>{if(!controller.signal.aborted&&s.date===data.date)setSummary(s)}).catch(()=>{})
    return ()=>controller.abort()
  },[view,data?.seller?.code,data?.date,revision])
  const [map,showMap]=useState(false)
  const orders=useOrders(data?.seller?.code,data?.date)
  useEffect(()=>{
    if(orders.changed&&!busy&&data&&online){
      setView("home");setProfileId(null);setSearch("");setFilter("all")
      setRevision(n=>n+1)
    }
  },[orders.changed,busy,data,online])
  const [filter,setFilter]=useState("all")
  const pending=data?.attention_progress?.pending??data?.planned??0
  const done=(data?.planned??0)-pending
  const percent=data?.planned?Math.round(100*done/data.planned):0
  const q=search.trim().toLowerCase()
  const rows=(data?.items||[]).filter(c=>{
    const ordered=orders.row?.details.some(d=>d.client===c.client_bsale_id)
    return (filter==="all"||(filter==="risk"?(summary?.items[c.client_bsale_id]?.days??0)>=30:(filter==="ordered"?ordered:filter==="pending"?!c.attention:!!c.attention)))&&
      [c.display_name,c.address,c.city,String(c.client_bsale_id)].join(" ").toLowerCase().includes(q)
  })
  function go(next:typeof view){
    setProfileId(null);setView(next);window.scrollTo(0,0)
  }
  const onBack=()=>go("home")
  const tiles=[["agenda","Mi ruta"],["clients","Mi cartera"],["recover","Recuperar"],["calls","Llamadas"],["catalog","Catálogo"],["offers","Ofertas"],["focus","Foco semanal"],["results","Resultados"]] as const
  return <div className="seller">
    {view==="catalog"?<Catalog/>:view==="focus"||view==="offers"?<><button onClick={onBack}>← Inicio</button><Commercial view={view}/></>:view==="calls"?<SalesCallList online={online} onBack={onBack}/>:
    view==="clients"||view==="recover"?<SalesClientTools key={view} recover={view==="recover"} onBack={onBack}/>:
    profileId!=null?<SalesProfile id={profileId} onBack={()=>setProfileId(null)}/>:<>
    <section className="card">
      <div className="sales-line"><div><small className="muted">{data?.date.split("-").reverse().join("/")}</small>
      <h2>{view==="home"?data?.seller?.name||"Mi jornada":view==="agenda"?"Mi ruta":"Mis resultados"}</h2></div>
      <button className="btn btn-ghost" aria-label="Actualizar agenda y pedidos" disabled={!online||busy||loading} onClick={()=>{orders.refresh();setRevision(n=>n+1)}}>↻</button></div>
      {!online?<div className="banner banner-error">Sin conexión. Necesitas internet para consultar o registrar gestiones.</div>:null}
      {error?<div className="banner banner-error" role="alert">{error}</div>:null}
      {loading?<p role="status" className="muted">Consultando tu agenda…</p>:null}
      {data&&!data.seller?<p className="muted">Tu cuenta PWA debe vincularse con un vendedor real desde Gestión vendedores PWA en el ERP. No se asigna una cartera automáticamente.</p>:null}
      {data?.seller?<><div className="meta-row"><span>Clientes programados</span><strong>{data.planned}</strong></div><div className="meta-row"><span>Jornada</span><strong>{data.journey?"Iniciada "+localTime(data.journey.started_at):"Sin iniciar"}</strong></div>
      {data.legacy_activity?<div className="banner banner-error">Ya hay actividad en la aplicación anterior para hoy. Consulta a gerencia; no se inicia una segunda jornada.</div>:null}
      {!data.journey?<button type="button" className="btn btn-primary" style={{width:"100%",marginTop:12}} disabled={!data.can_start||busy||loading||!online} onClick={()=>void start()}>{busy?"Confirmando inicio…":"Iniciar jornada"}</button>:<p role="status" style={{color:"var(--ok)"}}>Agenda guardada</p>}
      {!data.planned?<p className="muted">No hay clientes programados para este día en el rutero.</p>:null}</>:null}

      {data?.seller&&<><div className="sales-line"><span>{done} gestionados · {pending} pendientes</span><b>{percent}%</b></div>
      <progress value={percent} max={100} aria-label="Avance de ruta"/></>}
      {view==="results"&&data?.attention_progress&&<><p>Visitados {data.attention_progress.visited} · No visitados {data.attention_progress.not_visited}</p><p>Contactados {data.attention_progress.contacted} · Sin contacto {data.attention_progress.not_contacted}</p></>}
    </section>
    {data?.seller&&view!=="agenda"&&<OrderCard orders={orders} data={data} expanded={view==="results"}/>}
    {data?.seller&&view==="results"&&<Commercial view="results"/>}
    {data?.seller&&view==="home"&&<div className="sales-grid">{tiles.map(([key,title])=><button key={key} disabled={!online||busy||(key==="calls"&&data.legacy_activity)} onClick={()=>go(key)}>{title}</button>)}</div>}
    {view==="agenda"&&data?.seller?<section className="card">
      <div className="sales-actions">{[["all","Todos"],["pending","Pendientes"],["done","Gestionados"],["ordered","Con OC"],["risk","30+ días"]].map(([key,title])=><button key={key} disabled={(key==="ordered"&&!orders.row)||(key==="risk"&&!summary)} aria-pressed={filter===key} onClick={()=>setFilter(key)}>{title}</button>)}</div>
      {filter==="ordered"&&!orders.row&&<p>Órdenes sin confirmar.</p>}
      {summary&&summary.coverage.closed<summary.coverage.expected&&<small>Historial parcial hasta ayer. Verifica antes de contactar.</small>}
      <button onClick={()=>showMap(v=>!v)}>{map?"Ocultar mapa":"Ver mapa"}</button>
      {map&&<SalesMap rows={rows} select={id=>{setProfileId(id);window.scrollTo(0,0)}}/>}
      <input aria-label="Buscar cliente" placeholder="Buscar cliente, ciudad o dirección" value={search} onChange={e=>setSearch(e.target.value)} style={{width:"100%",minHeight:44,border:"1px solid var(--border)",borderRadius:12,padding:10,background:"var(--surface-2)",color:"var(--text)"}} />
      <p className="muted">{rows.length} de {data.planned} clientes</p>
      <div style={{display:"grid",gap:10}}>
      {rows.map(c=>{
        const nav=c.latitude!=null&&c.longitude!=null?buildGoogleMapsNavigation({latitude:c.latitude,longitude:c.longitude,city:c.city,clientName:c.display_name}).google_maps_url:buildAddressSearchUrl({address:c.address,city:c.city,clientName:c.display_name})
        const last=summary?.items[c.client_bsale_id]
        const phone=(c.phone||"").replace(/[^+\d]/g,"")
        return <article key={c.client_bsale_id} style={{border:"1px solid var(--border)",borderRadius:12,padding:12,background:"var(--surface-2)"}}>
          <div style={{display:"flex",justifyContent:"space-between",gap:8}}><strong>{c.position}. {c.display_name}</strong><span className="pill">{c.attention_type==="telefonico"?"Teléfono":"Terreno"}</span></div>
          <p className="muted" style={{margin:"6px 0"}}>{[c.address,c.city].filter(Boolean).join(" · ")||"Sin dirección"}</p>
          {last&&<small className="muted">Última venta registrada hace {last.days} días · {clp(last.net)} neto</small>}
          {c.observations?<p style={{fontSize:".88rem"}}>{c.observations}</p>:null}
          {data.journey&&data.attention_enabled?<div style={{display:"flex",gap:8,flexWrap:"wrap",marginBottom:8}}>
            <button aria-pressed={c.attention?.status==="done"} className={c.attention?.status==="done"?"btn btn-primary btn-compact":"btn btn-compact"} disabled={busy||loading||!online} onClick={()=>void mark(c,"done")}>{c.attention_type==="terreno"?"Visitado":"Contactado"}</button>
            <button aria-pressed={c.attention?.status==="not_done"} className={c.attention?.status==="not_done"?"btn btn-primary btn-compact":"btn btn-compact"} disabled={busy||loading||!online} onClick={()=>void mark(c,"not_done")}>{c.attention_type==="terreno"?"No visitado":"No contactado"}</button>
          </div>:null}
          {data.notes_enabled&&c.attention&&<details key={c.attention.recorded_at}><summary>{c.attention.reason||"Motivo y observación"}</summary>
          <form onSubmit={e=>{e.preventDefault();const f=new FormData(e.currentTarget);void mark(c,c.attention!.status,{reason:String(f.get("reason")||""),note:String(f.get("note")||"")})}}>
            <select name="reason" aria-label="Motivo" defaultValue={c.attention.reason||""}><option value="">Sin motivo</option>
            {["Local cerrado","Tiene stock","Precios altos","Compra a competencia","Solicita llamada","Sin dinero","Otro"].map(r=><option key={r}>{r}</option>)}</select>
            <textarea aria-label="Observación" name="note" maxLength={400} defaultValue={c.attention.note||""}/>
            <button disabled={busy||!online}>Guardar observación</button>
          </form></details>}
          {orders.row?.details.some(d=>d.client===c.client_bsale_id)&&<small className="sales-ok">Con pedido hoy</small>}
          <small className="muted">{c.attention?"Registrado a las "+localTime(c.attention.recorded_at):"Pendiente"}</small>
          <div className="sales-actions">
          <button className="btn btn-ghost btn-compact" disabled={!online||busy} onClick={()=>{setProfileId(c.client_bsale_id);window.scrollTo(0,0)}}>Ficha</button>
          {whatsapp(phone)&&<a className="btn btn-ghost btn-compact" href={whatsapp(phone)} target="_blank" rel="noreferrer">WhatsApp</a>}
            {nav&&c.attention_type==="terreno"?<a className="btn btn-ghost btn-compact" href={nav} target="_blank" rel="noopener noreferrer">{c.latitude==null?"Buscar dirección":"Cómo llegar"}</a>:null}
            {phone.length>=7?<a className="btn btn-ghost btn-compact" href={"tel:"+phone}>Llamar</a>:null}
          </div>
        </article>
      })}
      </div>
    </section>:null}

    </>}
    {data?.seller&&<nav aria-label="Vendedores">{([["home","Inicio"],["agenda","Ruta"],["clients","Clientes"],["catalog","Catálogo"],["results","Resultados"]] as const).map(([key,title])=><button key={key} disabled={busy} aria-current={view===key?"page":undefined} onClick={()=>go(key)}>{title}</button>)}</nav>}
  </div>
}
