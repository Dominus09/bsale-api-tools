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
    if(!code)return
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
  return {row,failed,changed:!!report&&report.date!==date,refresh:()=>setRevision(v=>v+1)}
}

export function OrderCard({data,orders,expanded=false}:{data:SalesToday;orders:ReturnType<typeof useOrders>;expanded?:boolean}){
  const {row,failed,changed,refresh}=orders
  return <section className="oc-card">
    <div className="sales-line"><strong>Pedidos de hoy · BC</strong><button onClick={refresh} aria-label="Actualizar pedidos">↻</button></div>
    {row?<><div className="sales-kpis">
      <div><b>{clp(row.net)}</b>Neto en OC</div><div><b>{row.orders}</b>Órdenes</div><div><b>{row.customers}</b>Clientes</div>
    </div><small>OC 33 registradas · Sin facturación incluida</small>
    <small>{row.synced?"Última sincronización de una OC · "+new Date(row.synced).toLocaleTimeString("es-CL",{timeZone:"America/Santiago",hour:"2-digit",minute:"2-digit"}):"Sin sincronización de OC visible hoy"}</small>
    {!!row.orders&&<details open={expanded}><summary>Ver pedidos</summary>{row.details.map(d=><div key={d.number} className="sales-line"><span>#{d.number} · {data.items.find(c=>c.client_bsale_id===d.client)?.display_name??(d.client?"Cliente "+d.client:"Sin cliente")}</span><b>{clp(d.net)}</b></div>)}</details>}</>:<p role="status">{changed?"Cambió el día. Actualiza la agenda.":failed?"Pedidos no disponibles. Reintenta con ↻.":"Consultando órdenes…"}</p>}
  </section>
}
