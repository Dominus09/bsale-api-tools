"use client"
import {photoPath} from "./sales-photos"
import {useEffect,useState} from "react"
import {getSellerOrders,type SellerOrders,type SalesToday} from "@/lib/api"

export const clp=(n:number|null)=>n==null?"Sin neto":new Intl.NumberFormat("es-CL",{style:"currency",currency:"CLP",maximumFractionDigits:0}).format(n)
export function whatsapp(value:string|null|undefined){
  const digits=(value||"").replace(/\D/g,"")
  const phone=/^9\d{8}$/.test(digits)?"56"+digits:digits
  return /^569\d{8}$/.test(phone)?"https://wa.me/"+phone:undefined
}
export function useOrders(code?:string,date?:string){
  const [report,setReport]=useState<SellerOrders|null>(null)
  const [failed,setFailed]=useState(false)
  const [revision,setRevision]=useState(0)
  useEffect(()=>{
    if(!code){setReport(null);return}
    let active=true
    let ctrl:AbortController|undefined
    async function refresh(){
      if(document.hidden)return
      ctrl?.abort()
      const current=new AbortController()
      ctrl=current
      try{
        const data=await getSellerOrders(current.signal)
        if(active&&!current.signal.aborted){
          setReport(data);setFailed(false)
        }
      }catch{
        if(active&&!current.signal.aborted){setReport(null);setFailed(true)}
      }
    }
    void refresh()
    const timer=setInterval(refresh,60000)
    document.addEventListener("visibilitychange",refresh)
    return ()=>{active=false;ctrl?.abort();clearInterval(timer);document.removeEventListener("visibilitychange",refresh)}
  },[code,date,revision])
  const row=report?.date===date?report?.items.find(r=>r.code===code):undefined
  return {row,failed,changed:!!report&&!!date&&report.date>date,refresh:()=>setRevision(v=>v+1)}
}

import type {routeProgress} from "@/lib/sales-field"
type Progress=ReturnType<typeof routeProgress>

export function RouteCard({progress,planned,review}:{progress:Progress;planned:number;review:()=>void}){
  const {attended,pending,missed,local,coverage,orders}=progress
  return <section className="card route-progress">
    <div className="sales-line"><h2>Mi ruta</h2><span>{planned} programados</span></div>
    <div className="route-counts">
      <div><b className="sales-ok">{attended}</b>Atendidos</div>
      <div><b className="sales-amber">{pending}</b>Pendientes</div>
      <div><b>{missed}</b>No atendidos</div>
    </div>
    {!!planned&&<><div className="sales-line"><small>Cobertura de atención</small><strong>{coverage}%</strong></div>
      <progress value={attended} max={planned} aria-label="Cobertura de atención"/></>}
    {!!local&&<small className="sales-amber">El avance incluye {local} {local===1?"gestión local":"gestiones locales"} por confirmar.</small>}
    {orders&&<>
      {orders.types.pending>0&&<button className="review-orders" onClick={review}>Revisar {orders.types.pending} {orders.types.pending===1?"pendiente":"pendientes"} con OC <span aria-hidden="true">›</span></button>}
      <details className="sales-detail">
        <summary>Clientes con OC por estado de atención</summary>
        <div className="meta-row"><span>Atendidos con OC</span><b>{orders.types.done}</b></div>
        <div className="meta-row"><span>Pendientes con OC</span><b>{orders.types.pending}</b></div>
        <div className="meta-row"><span>No atendidos con OC</span><b>{orders.types.not_done}</b></div>
        <div className="meta-row"><span>Fuera de la ruta de hoy</span><b>{orders.types.outside}</b></div>
        {!!orders.unidentified&&<small className="sales-amber">{orders.unidentified} OC sin cliente identificado</small>}
        <p>De {attended} atendidos, {orders.types.done} con OC y {attended-orders.types.done} sin OC registrada.</p>
        <small className="muted">Efectividad OC · {orders.effectiveness==null?"Sin atenciones":orders.effectiveness+"%"} · Cada cliente cuenta una vez. Se cruzan las OC sincronizadas de hoy con tu agenda.</small>
      </details>
    </>}
  </section>
}

export function OrderCard({data,orders,progress}:{data:SalesToday;orders:ReturnType<typeof useOrders>;progress:Progress}){
  const {row,failed,changed,refresh}=orders
  const labels={done:"Atendido",pending:"Atención pendiente",not_done:"No atendido",outside:"Fuera de ruta"}
  return <section className="oc-card">
    <div className="sales-line"><strong>Pedidos de hoy · BC</strong><button onClick={refresh} aria-label="Actualizar pedidos">↻</button></div>
    {row&&!row.synced&&!row.orders?<p>Esperando la primera sincronización de pedidos de hoy.</p>:row?<>
      <div className="sales-kpis">
        <div><b>{clp(row.net)}</b>Neto en OC</div><div><b>{row.orders}</b>Órdenes</div><div><b>{row.customers}</b>Clientes</div>
      </div>
      <small>OC 33 · Consulta cada minuto{row.synced?" · Última OC sincronizada a las "+new Date(row.synced).toLocaleTimeString("es-CL",{timeZone:"America/Santiago",hour:"2-digit",minute:"2-digit"}):""}</small>
      {!progress.orders&&<small>Cruce con la ruta por confirmar.</small>}
      {!!row.orders&&<details className="sales-detail"><summary>Ver pedidos</summary>{row.details.map(d=>
        <div key={d.number} className="oc-row"><span>#{d.number} · {data.items.find(c=>c.client_bsale_id===d.client)?.display_name??(d.client?"Cliente "+d.client:"Sin cliente")}
          {!!d.client&&progress.orders&&<small>{labels[progress.status.get(d.client)??"outside"]}</small>}</span>
          <b>{clp(d.net)}</b></div>)}</details>}
    </>:<p role="status">{changed?"Cambió el día. Actualiza la agenda.":failed?"Pedidos no disponibles. Reintenta con ↻.":"Consultando órdenes…"}</p>}
  </section>
}

import {getCommercialResults,type CommercialResults} from "@/lib/api"

export function Commercial({view}:{view:"results"|"focus"|"offers"}){
  const [data,set]=useState<CommercialResults|null>(null)
  const [error,fail]=useState(false)
  useEffect(()=>{
    const c=new AbortController()
    void getCommercialResults(c.signal).then(d=>{if(!c.signal.aborted)set(d)}).catch(()=>{if(!c.signal.aborted)fail(true)})
    return ()=>c.abort()
  },[])
  if(!data)return <p role="status">{error?"Información comercial no disponible.":"Consultando…"}</p>
  const ready=data.closed===data.expected&&data.closed>0
  const goal=data.plan?.net_goal
  const clients=data.plan?.client_goal
  return <section className="card">
    {view==="results"?<>
      <h2>Facturación del mes hasta ayer</h2>
      <p className="muted">Bodega Central · Solo documentos de vendedor único. Las NC se descuentan en su fecha de emisión.</p>
      {!ready?<p role="status">Pendiente de cierre · {data.closed} de {data.expected} días disponibles</p>:<>
      <div className="sales-line">Neto con NC <b>{clp(data.net)}</b></div>
      <div className="sales-line">Clientes compradores <b>{data.buyers}</b></div></>}
      {goal&&<p>Meta neta {clp(goal)} {ready&&data.net!=null&&" · "+Math.round(100*data.net/goal)+"% · Faltan "+clp(Math.max(0,goal-data.net))}</p>}
      {clients&&<p>Meta de clientes {clients} {ready&&" · "+Math.round(100*data.buyers/clients)+"%"}</p>}
    </>:<><h2>{view==="focus"?"Foco semanal":"Estrategias de ruta"}</h2>
      {view==="offers"&&<small>Condiciones de esta semana. Verifica el mínimo por producto antes de aplicar el descuento en Bsale.</small>}
      <p style={{whiteSpace:"pre-wrap",overflowWrap:"anywhere"}}>{data.plan?.[view]||"Sin publicaciones para esta semana."}</p></>}
  </section>
}

export function ProductPhoto({url}:{url?:string|null}){
  const path=photoPath(url)
  const [retry,refresh]=useState(0)
  useEffect(()=>{
    const reload=()=>refresh(n=>n+1)
    window.addEventListener("online",reload)
    window.addEventListener("catalog-photos-ready",reload)
    return ()=>{
      window.removeEventListener("online",reload)
      window.removeEventListener("catalog-photos-ready",reload)
    }
  },[])
  if(!path)return null
  return <img key={path+":"+retry} loading="lazy" src={path} width={50} height={56} alt="" referrerPolicy="no-referrer" style={{float:"right",objectFit:"contain",background:"white",borderRadius:8,marginLeft:6}} onError={e=>{const img=e.currentTarget;if(navigator.onLine&&url&&img.src!==url)img.src=url;else img.hidden=true}}/>
}
