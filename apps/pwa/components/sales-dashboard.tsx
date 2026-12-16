"use client"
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

export function OrderCard({data,orders,expanded=false}:{data:SalesToday;orders:ReturnType<typeof useOrders>;expanded?:boolean}){
  const {row,failed,changed,refresh}=orders
  return <section className="oc-card">
    <div className="sales-line"><strong>Pedidos de hoy · BC</strong><button onClick={refresh} aria-label="Actualizar pedidos">↻</button></div>
    {row?<><div className="sales-kpis">
      <div><b>{clp(row.net)}</b>Neto en OC</div><div><b>{row.orders}</b>Órdenes</div><div><b>{row.customers}</b>Clientes</div>
    </div><small>OC 33 registradas · Actualización cada minuto</small>
    <small>{row.synced?"Última sincronización de una OC · "+new Date(row.synced).toLocaleTimeString("es-CL",{timeZone:"America/Santiago",hour:"2-digit",minute:"2-digit"}):"Sin sincronización de OC visible hoy"}</small>
    {!!row.orders&&<details open={expanded}><summary>Ver pedidos</summary>{row.details.map(d=><div key={d.number} className="sales-line"><span>#{d.number} · {data.items.find(c=>c.client_bsale_id===d.client)?.display_name??(d.client?"Cliente "+d.client:"Sin cliente")}</span><b>{clp(d.net)}</b></div>)}</details>}</>:<p role="status">{changed?"Cambió el día. Actualiza la agenda.":failed?"Pedidos no disponibles. Reintenta con ↻.":"Consultando órdenes…"}</p>}
  </section>
}

import {getCommercialResults,getSalesCatalog,type CommercialResults,type SalesCatalog} from "@/lib/api"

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
    </>:<><h2>{view==="focus"?"Foco semanal":"Ofertas de la semana"}</h2>
      <p style={{whiteSpace:"pre-wrap",overflowWrap:"anywhere"}}>{data.plan?.[view]||"Sin publicaciones para esta semana."}</p></>}
  </section>
}

export function ProductPhoto({url}:{url?:string|null}){
  if(!url||!/^https:\/\/cat\.quillotana\.cl\/products\/[a-zA-Z0-9_-]+\.webp$/.test(url))return null
  return <img key={url} loading="lazy" src={url} width={50} height={56} alt="" referrerPolicy="no-referrer" style={{float:"right",objectFit:"contain",background:"white",borderRadius:8,marginLeft:6}} onError={e=>{e.currentTarget.hidden=true}}/>
}

export function Catalog(){
  const [q,search]=useState("")
  const [data,set]=useState<SalesCatalog|null>(null)
  const [error,fail]=useState(false)
  useEffect(()=>{
    const c=new AbortController()
    set(null);fail(false)
    const timer=setTimeout(()=>{
      void getSalesCatalog(q,c.signal).then(d=>{if(!c.signal.aborted)set(d)}).catch(()=>{if(!c.signal.aborted)fail(true)})
    },300)
    return ()=>{clearTimeout(timer);c.abort()}
  },[q])
  return <section className="card"><h2>Catálogo · Bodega Central</h2>
    <p className="muted">Precio bruto de referencia · Ruta/Web 13. Confirma la lista para clientes con condiciones especiales.</p>
    <input maxLength={80} value={q} placeholder="Producto, variante o código" aria-label="Buscar producto" onChange={e=>search(e.target.value)}/>
    {!data?<p>{error?"Catálogo no disponible.":"Buscando…"}</p>:<>
    {data.more&&<p>Primeros 50 resultados. Escribe más para acotar.</p>}
    {!data.items.length&&<p>Sin coincidencias.</p>}
    {data.items.map(p=><article key={p.id} style={{padding:"10px 0",borderBottom:"1px solid var(--border)"}}>
      <ProductPhoto url={p.photo}/><small className="muted">{p.category} · {p.code}</small><b>{p.name}</b> {p.description}
      <div>{p.route_price!=null?clp(p.route_price):"Precio por confirmar"}</div>
      <small>{p.units_per_box? p.units_per_box+" un./caja · ":""}{p.available==null?"Stock por confirmar":p.available+" un. disponibles · "+new Date(p.api_fetched_at!).toLocaleTimeString("es-CL",{timeZone:"America/Santiago"})}</small>
    </article>)}</>}
  </section>
}
