"use client"

import {useCallback,useEffect,useRef,useState} from "react"
import {Card,CardHeader,CardTitle,CardContent} from "@/components/ui/card"
import {Button} from "@/components/ui/button"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders} from "@/lib/api"

type Line={id:number;name:string;description:string;code:string;count:number;eligible:number;rate:number;requested:number;gross:number;box:number|null}
type Ticket={
  ticket:string;client_id:number;status:"pending"|"rejected"|"approved";requested_at:string;decided_at:string|null
  store:string;payment:string;delivery:string|null;island:boolean;margin:number|null
  quote:{customer:string;seller:string;lines:Line[];base:number;gross:number;net:number|null}
}
const path="/distribuidora/sales-management/discount-requests"
const money=(v:number|null)=>v==null?"Sin datos":"$"+v.toLocaleString("es-CL")
const time=(iso:string)=>new Date(iso).toLocaleTimeString("es-CL",{timeZone:"America/Santiago",hour:"2-digit",minute:"2-digit"})
async function fetchData<T>(action=""):Promise<T>{
  const res=await fetch(getApiBaseUrl()+path+action,{headers:getAuthHeaders(),cache:"no-store",method:action?"POST":"GET"})
  const data=await res.json().catch(()=>null)
  if(!res.ok||!data)throw Error(typeof data?.detail==="string"?data.detail:"No se confirmó la operación. Actualiza las solicitudes.")
  return data as T
}

export function DiscountRequests(){
  const [rows,setRows]=useState<Ticket[]|null>(null)
  const [busy,setBusy]=useState("")
  const [error,fail]=useState("")
  const [message,notify]=useState("")
  const [history,toggle]=useState(false)
  const version=useRef(0)
  const loading=useRef(false)
  const refresh=useCallback(async()=>{
    const id=++version.current
    try{
      const data=await fetchData<{items:Ticket[]}>()
      if(id===version.current){setRows(data.items);fail("")}
    }catch(e){if(id===version.current)fail(e instanceof Error?e.message:"No se pudo actualizar.")}
  },[])
  useEffect(()=>{
    const update=()=>{if(!document.hidden&&!loading.current)void refresh()}
    update()
    const timer=setInterval(update,30000)
    document.addEventListener("visibilitychange",update)
    return ()=>{version.current++;clearInterval(timer);document.removeEventListener("visibilitychange",update)}
  },[refresh])
  async function decide(item:Ticket,approve:boolean){
    if(loading.current)return
    const q=item.quote
    const text=approve?"¿Autorizar solo con factura por "+money(q.gross)+" para "+q.customer+"?":
      "¿Rechazar la solicitud de "+q.customer+" y mantener el total de "+money(q.base)+"?"
    if(!confirm(text))return
    loading.current=true;version.current++;setBusy(item.ticket);notify("")
    try{
      await fetchData("/"+encodeURIComponent(item.ticket)+(approve?"/approve":"/reject"))
      notify((approve?"Autorizado con factura · ":"Rechazado · ")+q.customer)
    }catch(e){notify(e instanceof Error?e.message:"No se confirmó la decisión.")}
    finally{await refresh();loading.current=false;setBusy("")}
  }
  const pending=rows?.filter(r=>r.status==="pending").length??0
  return <Card>
    <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-2">
      <CardTitle>Descuentos de hoy {rows&&<span className="text-sm font-medium text-muted-foreground">· {pending} pendientes</span>}</CardTitle>
      <Button variant="outline" disabled={!!busy} onClick={()=>void refresh()}>Actualizar solicitudes</Button>
    </CardHeader>
    <CardContent className="space-y-3 text-sm">
      <p className="text-muted-foreground">Solo con factura. Una autorización vale hasta el cierre del día para este pedido exacto.</p>
      {message&&<p role="status" className="font-semibold">{message}</p>}
      {error&&<p role="alert" className="text-destructive">{error}</p>}
      {!rows&&!error&&<p>Consultando solicitudes…</p>}
      {rows&&!pending&&!error&&<p>Sin solicitudes pendientes.</p>}
      {rows&&rows.length>pending&&<Button variant="outline" size="sm" onClick={()=>toggle(!history)}>{history?"Ocultar":"Ver"} resueltas ({rows.length-pending})</Button>}
      {rows?.filter(r=>history||r.status==="pending").map(item=>{
        const q=item.quote
        const rates=[...new Set(q.lines.filter(l=>l.requested>l.rate).map(l=>l.requested+"%"))]
        return <details className="rounded-xl border p-3" key={item.ticket}>
          <summary className="cursor-pointer">
            <strong>{q.customer} · {rates.join(" y ")}</strong> · {q.seller} · {time(item.requested_at)}
            <span className="ml-2 font-semibold">{item.status==="pending"?"Pendiente":item.status==="approved"?"Aprobada":"Rechazada"}</span>
            <span className="mt-1 block text-muted-foreground">Total solicitado {money(q.gross)} · Descuento adicional {money(q.base-q.gross)}</span>
          </summary>
          <p className="mt-3">{[item.store!==q.customer&&item.store,"Cliente #"+item.client_id,item.island?"Melinka":"Ruta Facturas",item.payment,item.delivery&&"Entrega "+item.delivery.split("-").reverse().join("/")].filter(Boolean).join(" · ")}</p>
          <div className="my-3 grid grid-cols-2 gap-3 rounded-lg bg-muted p-3 tabular-nums md:grid-cols-4">
            <div>Con tope vendedor<strong className="block">{money(q.base)}</strong></div>
            <div>Con autorización<strong className="block">{money(q.gross)}</strong></div>
            <div>Neto estimado<strong className="block">{money(q.net)}</strong></div>
            <div>Margen estimado<strong className="block">{item.margin==null?"Sin datos suficientes":Number(item.margin).toLocaleString("es-CL")+"%"}</strong></div>
          </div>
          <p className="text-xs text-muted-foreground">Margen sobre el neto solicitado, según el costo promedio neto disponible.</p>
          <ul className="my-3 divide-y border-y">
            {q.lines.map(l=><li key={l.id} className="grid grid-cols-[minmax(0,1fr)_auto] items-start gap-2 py-3 tabular-nums">
              <div className="min-w-0 break-words">
                <strong>{[l.name,l.description].filter(Boolean).join(" · ")}</strong>
                <p className="text-xs text-muted-foreground">{l.code||"ID "+l.id} · {l.count} un.
                  {!!l.box&&l.box>1&&" · Caja de "+l.box}</p>
                {!!l.requested&&l.eligible<l.count&&<small>{l.count-l.eligible} un. a precio de lista</small>}
              </div>
              <div className="text-right"><strong>{money(l.gross)}</strong>
                <p className={l.rate!==l.requested?"font-semibold text-amber-700 dark:text-amber-300":"text-muted-foreground"}>
                  {l.rate!==l.requested?l.rate+"% → "+l.requested+"%":l.rate+"%"}
                </p>
                {!!l.requested&&<small>en {l.eligible} un.</small>}
              </div>
            </li>)}
          </ul>
          {item.status==="pending"?<div className="flex flex-wrap justify-end gap-2">
            <Button variant="outline" disabled={!!busy||!!error} onClick={()=>void decide(item,false)}>Rechazar</Button>
            <Button disabled={!!busy||!!error} onClick={()=>void decide(item,true)}>{busy===item.ticket?"Guardando…":"Aprobar con factura"}</Button>
          </div>:item.decided_at&&<p>Resuelta a las {time(item.decided_at)}</p>}
        </details>
      })}
    </CardContent>
  </Card>
}
