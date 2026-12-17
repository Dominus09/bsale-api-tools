"use client"

import {ContactContext} from "./use-sales-contacts"
import { useContext, useEffect, useRef, useState } from "react"
import { getSalesCalls, recordSalesCall, type SalesCalls, type SalesAttentionStatus } from "@/lib/api"

export function SalesCallList({onBack,online}:{onBack:()=>void;online:boolean}) {
  const [list,setList] = useState<SalesCalls|null>(null)
  const [search,setSearch] = useState("")
  const [onlyPhone,setOnlyPhone] = useState(true)
  const [busy,setBusy] = useState(false)
  const [error,setError] = useState("")
  const [feedback,setFeedback] = useState("")
  const [refresh,setRefresh] = useState(0)
  const lock = useRef(false)
  const version = useRef(0)
  useEffect(()=>{
    const controller = new AbortController()
    const current = ++version.current
    setList(null)
    setFeedback("")
    setError("")
    if (!online) return
    void getSalesCalls(controller.signal).then(value=>{
      if (current===version.current) setList(value)
    }).catch(e=>{
      if (!controller.signal.aborted) setError(e instanceof Error?e.message:"No se pudo cargar la cartera.")
    })
    return ()=>controller.abort()
  },[online,refresh])

  async function record(client:SalesCalls["items"][number],status:SalesAttentionStatus) {
    if (!online || !list || lock.current) return
    const result = status==="done"?"Contactado":"No contactado"
    if (!window.confirm(client.name+" · ¿Registrar llamada como «"+result+"»?")) return
    lock.current=true
    setBusy(true)
    setFeedback("")
    const current=version.current
    try {
      const updated=await recordSalesCall(client.id,list.date,status,crypto.randomUUID())
      if(current===version.current){
        setList(updated)
        setFeedback(client.name+" · "+result)
      }
    } catch(e) {
      if(current===version.current){
        setList(null)
        setError((e instanceof Error?e.message:"No se confirmó la llamada.")+" Actualiza y revisa el último intento.")
      }
    } finally { lock.current=false; setBusy(false) }
  }
  const query=search.trim().toLowerCase()
  const contacts=useContext(ContactContext)
  const rows=list?.items.map(c=>{
    const info=contacts?.byId.get(c.id)?.data
    return info?{...c,phone:info.phone?"+56"+info.phone:null}:c
  }).filter(c=>(!onlyPhone||c.phone_only)&&
    [c.name,c.city,c.phone,c.id].join(" ").toLowerCase().includes(query))??[]
  return <section className="card" style={{display:"grid",gap:12}}>
    <button className="btn btn-ghost" disabled={busy} onClick={onBack}>Volver a mi jornada</button>
    <h2>Llamadas de la semana</h2>
    <p className="muted">Opcionales · Registra cada intento. Puedes llamar también a clientes de terreno sin modificar sus visitas.</p>
    {!online?<p role="alert">Se necesita conexión.</p>:error?<p role="alert">{error}</p>:!list?<p role="status">Cargando cartera…</p>:null}
    <button className="btn btn-ghost" disabled={!online||busy} onClick={()=>setRefresh(n=>n+1)}>Actualizar llamadas</button>
    {list?<><div className="meta-row"><span>Desde el lunes hasta {list.date}</span><strong>{list.items.reduce((n,c)=>n+c.attempts,0)} intentos</strong></div>
    <div style={{display:"flex",gap:8,flexWrap:"wrap"}}>
    {[true,false].map(value=><button key={String(value)} aria-pressed={onlyPhone===value}
      className={onlyPhone===value?"btn btn-primary":"btn btn-ghost"} onClick={()=>setOnlyPhone(value)}>
      {value?"Telefónicos":"Toda mi cartera"}</button>)}</div>
    <input type="search" aria-label="Buscar en llamadas" placeholder="Cliente, ciudad o teléfono" value={search}
      onChange={e=>setSearch(e.target.value)} style={{minHeight:44,padding:10,borderRadius:12,border:"1px solid var(--border)",background:"var(--surface-2)",color:"var(--text)"}}/>
    <span role="status">{feedback||rows.length+" clientes"}</span>
    {rows.map(c=>{
      const phone=(c.phone||"").replace(/[^+\d]/g,"")
      return <article key={c.id} style={{border:"1px solid var(--border)",borderRadius:14,padding:14}}>
        <strong>{c.name}</strong><p className="muted">{c.city} · {c.attempts} intentos · {c.reached} contactos</p>
        {c.last_at?<p>Última llamada · {new Date(c.last_at).toLocaleString("es-CL",{timeZone:"America/Santiago",weekday:"short",hour:"2-digit",minute:"2-digit"})} · {c.last_result==="done"?"Contactado":"No contactado"}</p>:null}
        <div style={{display:"flex",gap:8,flexWrap:"wrap"}}>
          {phone.length>=7?<a className="btn btn-ghost" href={"tel:"+phone}>Llamar</a>:<span>Sin teléfono registrado</span>}
          <button className="btn btn-primary" disabled={busy||!online} onClick={()=>void record(c,"done")}>Contactado</button>
          <button className="btn btn-ghost" disabled={busy||!online} onClick={()=>void record(c,"not_done")}>No contactado</button>
        </div>
      </article>
    })}</>:null}
  </section>
}
