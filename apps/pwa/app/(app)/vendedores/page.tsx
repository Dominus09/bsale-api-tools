"use client"

import { useEffect, useRef, useState } from "react"
import Link from "next/link"
import { getSalesToday, startSalesToday, markSalesAttention, type SalesToday, type SalesAgendaClient, type SalesAttentionStatus } from "@/lib/api"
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
  const [view,setView]=useState<"agenda"|"clients"|"calls">("agenda")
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

  async function mark(c:SalesAgendaClient,status:SalesAttentionStatus){
    if(!data?.journey||starting.current||!online||c.attention?.status===status)return
    starting.current=true;setBusy(true);setError("")
    try{
      const next=await markSalesAttention(data.journey.id,c.client_bsale_id,data.date,status,c.attention?.status??null)
      version.current++;setData(next);setLoading(false)
    }catch(e){setError((e instanceof Error?e.message:"No se confirmó el cambio.")+" Actualiza la agenda antes de reintentar.")}
    finally{starting.current=false;setBusy(false)}
  }
  if(view==="calls")return <SalesCallList online={online} onBack={()=>setView("agenda")}/>
  if(view==="clients")return <SalesClientTools onBack={()=>setView("agenda")}/>
  if(profileId!=null)return <SalesProfile id={profileId} onBack={()=>setProfileId(null)}/>
  const q=search.trim().toLowerCase()
  const rows=(data?.items||[]).filter(c=>!q||[c.display_name,c.address,c.city,String(c.client_bsale_id)].join(" ").toLowerCase().includes(q))
  return <div style={{display:"grid",gap:12}}>
    <section className="card">
      <p className="module-picker-kicker">Vendedores · piloto online</p>
      <h2>Mi jornada</h2>
      <p className="muted">{data?.date || "Fecha operativa de Chile"}{data?.seller ? " · "+data.seller.name : ""}</p>
      {!online?<div className="banner banner-error">Sin conexión. Esta primera versión requiere conexión para consultar e iniciar una jornada.</div>:null}
      {error?<div className="banner banner-error" role="alert">{error}</div>:null}
      {loading?<p role="status" className="muted">Consultando tu agenda…</p>:null}
      {data&&!data.seller?<p className="muted">Tu cuenta PWA debe vincularse con un vendedor real desde Gestión vendedores PWA en el ERP. No se asigna una cartera automáticamente.</p>:null}
      {data?.seller?<><div className="meta-row"><span>Clientes programados</span><strong>{data.planned}</strong></div><div className="meta-row"><span>Jornada</span><strong>{data.journey?"Iniciada "+localTime(data.journey.started_at):"Sin iniciar"}</strong></div>
      {data.legacy_activity?<div className="banner banner-error">Ya hay actividad en la aplicación anterior para hoy. Consulta a gerencia; no se inicia una segunda jornada.</div>:null}
      {!data.journey?<button type="button" className="btn btn-primary" style={{width:"100%",marginTop:12}} disabled={!data.can_start||busy||loading||!online} onClick={()=>void start()}>{busy?"Confirmando inicio…":"Iniciar jornada"}</button>:<p role="status" style={{color:"var(--ok)"}}>Inicio confirmado en el servidor. Agenda guardada.</p>}
      {!data.planned?<p className="muted">No hay clientes programados para este día en el rutero.</p>:null}</>:null}
      <button type="button" className="btn btn-ghost" disabled={busy||loading||!online} onClick={()=>setRevision(v=>v+1)}>Actualizar agenda</button>
      {data?.seller?<button className="btn btn-primary" style={{width:"100%",marginTop:10}} disabled={!online||busy} onClick={()=>setView("clients")}>Mi cartera · Recuperar clientes</button>:null}
      {data?.seller?<button className="btn btn-ghost" style={{width:"100%",marginTop:10}} disabled={!online||busy||data.legacy_activity} onClick={()=>setView("calls")}>Llamadas de la semana · Opcionales</button>:null}
      {data?.attention_progress?<><div className="meta-row"><span>Visitados / No visitados</span><strong>{data.attention_progress.visited} / {data.attention_progress.not_visited}</strong></div><div className="meta-row"><span>Contactados / No contactados</span><strong>{data.attention_progress.contacted} / {data.attention_progress.not_contacted}</strong></div><div className="meta-row"><span>Sin marcar</span><strong>{data.attention_progress.pending}</strong></div></>:null}
    </section>
    {data?.seller?<section className="card">
      <h2>Agenda del día</h2>
      <p className="muted">{data.journey?"Agenda registrada al iniciar.":"Clientes del rutero para el día de atención."} {data.attention_enabled?"Marca cada atención con un toque. Las compras se consultan desde Bsale.":"Registro de visitas pendiente de habilitación."}</p>
      <input aria-label="Buscar cliente" placeholder="Buscar cliente, ciudad o dirección" value={search} onChange={e=>setSearch(e.target.value)} style={{width:"100%",minHeight:44,border:"1px solid var(--border)",borderRadius:12,padding:10,background:"var(--surface-2)",color:"var(--text)"}} />
      <p className="muted">{rows.length} de {data.planned} clientes</p>
      <div style={{display:"grid",gap:10}}>
      {rows.map(c=>{
        const nav=c.latitude!=null&&c.longitude!=null?buildGoogleMapsNavigation({latitude:c.latitude,longitude:c.longitude,city:c.city,clientName:c.display_name}).google_maps_url:buildAddressSearchUrl({address:c.address,city:c.city,clientName:c.display_name})
        const phone=(c.phone||"").replace(/[^+\d]/g,"")
        return <article key={c.client_bsale_id} style={{border:"1px solid var(--border)",borderRadius:12,padding:12,background:"var(--surface-2)"}}>
          <div style={{display:"flex",justifyContent:"space-between",gap:8}}><strong>{c.position}. {c.display_name}</strong><span className="pill">{c.attention_type==="telefonico"?"Teléfono":"Terreno"}</span></div>
          <p className="muted" style={{margin:"6px 0"}}>{[c.address,c.city].filter(Boolean).join(" · ")||"Sin dirección"}</p>
          {c.observations?<p style={{fontSize:".88rem"}}>{c.observations}</p>:null}
          {data.journey&&data.attention_enabled?<div style={{display:"flex",gap:8,flexWrap:"wrap",marginBottom:8}}>
            <button aria-pressed={c.attention?.status==="done"} className={c.attention?.status==="done"?"btn btn-primary btn-compact":"btn btn-compact"} disabled={busy||loading||!online} onClick={()=>void mark(c,"done")}>{c.attention_type==="terreno"?"Visitado":"Contactado"}</button>
            <button aria-pressed={c.attention?.status==="not_done"} className={c.attention?.status==="not_done"?"btn btn-primary btn-compact":"btn btn-compact"} disabled={busy||loading||!online} onClick={()=>void mark(c,"not_done")}>{c.attention_type==="terreno"?"No visitado":"No contactado"}</button>
          </div>:null}
          <p className="muted">{c.attention?"Registrado a las "+localTime(c.attention.recorded_at):"Sin marcar"}</p>
          <button className="btn btn-ghost btn-compact" disabled={!online||busy} onClick={()=>setProfileId(c.client_bsale_id)}>Historial y qué ofrecer</button>
          <div style={{display:"flex",gap:8,flexWrap:"wrap"}}>
            {nav&&c.attention_type==="terreno"?<a className="btn btn-ghost btn-compact" href={nav} target="_blank" rel="noopener noreferrer">{c.latitude==null?"Buscar dirección":"Cómo llegar"}</a>:null}
            {phone.length>=7?<a className="btn btn-ghost btn-compact" href={"tel:"+phone}>Llamar</a>:null}
          </div>
        </article>
      })}
      </div>
    </section>:null}
    <Link className="btn" href="/modulos" onClick={()=>setActiveModuleId(null)}>Cambiar módulo</Link>
  </div>
}
