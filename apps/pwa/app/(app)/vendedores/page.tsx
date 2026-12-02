"use client"

import { useEffect, useRef, useState } from "react"
import Link from "next/link"
import { ApiError, getSalesToday, startSalesToday, closeSalesJourney, type SalesToday, type SalesAgendaClient } from "@/lib/api"
import { SalesVisitForm, salesResultLabels } from "@/components/sales-visit-form"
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
  const [selected,setSelected] = useState<{journeyId:number;date:string;client:SalesAgendaClient}|null>(null)
  const [pendingReason,setPendingReason] = useState("")
  const readVersion=useRef(0)

  useEffect(() => {
    function sync() { setOnline(navigator.onLine); if(navigator.onLine) setRevision(v=>v+1) }
    setOnline(navigator.onLine)
    window.addEventListener("online",sync)
    window.addEventListener("offline",sync)
    return () => { window.removeEventListener("online",sync); window.removeEventListener("offline",sync) }
  },[])

  useEffect(() => {
    const controller=new AbortController()
    const version=++readVersion.current
    setLoading(true);setError("")
    if(!online) {setLoading(false);return}
    void getSalesToday(controller.signal).then(value=>{
      if(!controller.signal.aborted&&version===readVersion.current){setData(value);setActiveModuleId("vendedores")}
    }).catch(e=>{if(!controller.signal.aborted&&version===readVersion.current){
      if(e instanceof ApiError&&(e.status===401||e.status===403)){setData(null);setSelected(null)}
      setError(e instanceof Error?e.message:"No se pudo consultar la agenda.")
    }})
      .finally(()=>{if(!controller.signal.aborted&&version===readVersion.current)setLoading(false)})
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

  function saved(value:SalesToday){readVersion.current++;setLoading(false);setData(value);setSelected(null)}
  async function closeDay(){
    if(!data?.journey||!data.progress||data.progress.closed_at||!online||starting.current)return
    if(data.progress.pending&&!pendingReason.trim()){setError("Justifica los clientes pendientes.");return}
    if(!window.confirm("¿Cerrar jornada comercial? No podrás agregar más gestiones hoy."))return
    starting.current=true;setBusy(true);setError("")
    try{saved(await closeSalesJourney(data.journey.id,data.date,pendingReason.trim()||null))}
    catch(e){setError(e instanceof Error?e.message:"No se confirmó el cierre. Actualiza antes de reintentar.")}
    finally{starting.current=false;setBusy(false)}
  }
  const activeSelection=selected&&data?.journey?.id===selected.journeyId&&!data.progress?.closed_at&&!data.items.find(c=>c.client_bsale_id===selected.client.client_bsale_id)?.visit
  if(activeSelection&&selected)return <SalesVisitForm key={selected.journeyId+":"+selected.client.client_bsale_id} client={selected.client} journeyId={selected.journeyId} date={selected.date} online={online} onSaved={saved} onCancel={()=>setSelected(null)}/>
  const q=search.trim().toLowerCase()
  const rows=(data?.items||[]).filter(c=>!q||[c.display_name,c.address,c.city,String(c.client_bsale_id)].join(" ").toLowerCase().includes(q))
  return <div style={{display:"grid",gap:12}}>
    <section className="card">
      <p className="module-picker-kicker">Vendedores · piloto online</p>
      <h2>Mi jornada</h2>
      <p className="muted">{data?.date || "Fecha operativa de Chile"}{data?.seller ? " · "+data.seller.name : ""}</p>
      {!online?<div className="banner banner-error">Sin conexión. El piloto requiere conexión para confirmar gestiones.</div>:null}
      {error?<div className="banner banner-error" role="alert">{error}</div>:null}
      {loading?<p role="status" className="muted">Consultando tu agenda…</p>:null}
      {data&&!data.seller?<p className="muted">Tu cuenta PWA debe vincularse con un vendedor real desde Gestión vendedores PWA en el ERP. No se asigna una cartera automáticamente.</p>:null}
      {data?.seller?<><div className="meta-row"><span>Clientes programados</span><strong>{data.planned}</strong></div><div className="meta-row"><span>Jornada</span><strong>{data.journey?"Iniciada "+localTime(data.journey.started_at):"Sin iniciar"}</strong></div>
      {data.legacy_activity?<div className="banner banner-error">Ya hay actividad en la aplicación anterior para hoy. Consulta a gerencia; no se inicia una segunda jornada.</div>:null}
      {!data.journey?<button type="button" className="btn btn-primary" style={{width:"100%",marginTop:12}} disabled={!data.can_start||busy||loading||!online} onClick={()=>void start()}>{busy?"Confirmando inicio…":"Iniciar jornada"}</button>:<p role="status" style={{color:"var(--ok)"}}>{data.progress?.closed_at?"Jornada cerrada · "+localTime(data.progress.closed_at):"Inicio confirmado en el servidor. Agenda guardada."}</p>}
      {!data.planned?<p className="muted">No hay clientes programados para este día en el rutero.</p>:null}</>:null}
      <button type="button" className="btn btn-ghost" disabled={busy||loading||!online} onClick={()=>setRevision(v=>v+1)}>Actualizar agenda</button>
    </section>
    {data?.progress?<section className="card">
      <h2>Avance comercial</h2>
      <div className="meta-row"><span>Gestiones registradas</span><strong>{data.progress.managed} / {data.planned}</strong></div>
      <div className="meta-row"><span>Pendientes</span><strong>{data.progress.pending}</strong></div>
      <div className="meta-row"><span>Pedidos declarados</span><strong>{data.progress.order_declared}</strong></div>
      <div className="meta-row"><span>Terreno / teléfono</span><strong>{data.progress.field} / {data.progress.telephone}</strong></div>
      <div className="meta-row"><span>GPS por revisar</span><strong>{data.progress.review}</strong></div>
      <p className="muted">Pedidos declarados, no ventas Bsale confirmadas.</p>
    </section>:null}
    {data?.seller?<section className="card">
      <h2>Agenda del día</h2>
      <p className="muted">{data.journey?"Agenda registrada al iniciar.":"Clientes del rutero para el día de atención."} {data.visits_enabled?"Registra cada gestión después de atender al cliente.":"El registro de visitas requiere la migración 073."}</p>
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
          {c.visit?<p style={{color:"var(--ok)"}}>{salesResultLabels[c.visit.result]} · {localTime(c.visit.recorded_at)}{c.visit.location_status==="review"?" · GPS por revisar":""}</p>:<p className="muted">Pendiente</p>}
          {!c.visit&&data.journey&&data.visits_enabled&&!data.progress?.closed_at?<button type="button" className="btn btn-primary btn-compact" disabled={!online||busy||loading} onClick={()=>{if(data.journey)setSelected({journeyId:data.journey.id,date:data.date,client:c})}}>Gestionar cliente</button>:null}
          <div style={{display:"flex",gap:8,flexWrap:"wrap"}}>
            {nav&&c.attention_type==="terreno"?<a className="btn btn-ghost btn-compact" href={nav} target="_blank" rel="noopener noreferrer">{c.latitude==null?"Buscar dirección":"Cómo llegar"}</a>:null}
            {phone.length>=7?<a className="btn btn-ghost btn-compact" href={"tel:"+phone}>Llamar</a>:null}
          </div>
        </article>
      })}
      </div>
    </section>:null}
    {data?.journey&&data.progress&&!data.progress.closed_at?<section className="card" style={{display:"grid",gap:10}}>
      <h2>Cerrar jornada</h2>
      {data.progress.pending>0?<label>Motivo de {data.progress.pending} pendientes<textarea rows={2} maxLength={500} value={pendingReason} onChange={e=>setPendingReason(e.target.value)} style={{width:"100%",background:"var(--surface-2)",color:"var(--text)",padding:10,borderRadius:8}}/></label>:null}
      <button type="button" className="btn" disabled={busy||loading||!online} onClick={()=>void closeDay()}>Cerrar jornada</button>
    </section>:null}
    <Link className="btn" href="/modulos" onClick={()=>setActiveModuleId(null)}>Cambiar módulo</Link>
  </div>
}
