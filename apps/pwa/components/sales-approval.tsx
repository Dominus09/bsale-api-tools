"use client"

import {useEffect,useRef,useState} from "react"
import {cancelDiscount,discountTicket,type DiscountTicket} from "@/lib/api"
import {sameLogin,type Login} from "@/lib/sales-storage"
import {clp} from "./sales-dashboard"

type Quote={ticket?:string;payload:string;online:boolean;login:Login;base:number|null;requested:number|null}
type Checked={payload:string;result:DiscountTicket}

// Persist only the request identifier. A stored draft cannot grant itself a discount.
export function useInvoiceApproval({ticket,payload,online,login,base,requested}:Quote){
  const [checked,set]=useState<Checked>()
  const [error,fail]=useState("")
  const [attempt,retry]=useState(0)
  const [sending,send]=useState(false)
  const requestId=useRef<{payload:string;id:string}|undefined>(undefined)
  const current=online&&ticket&&checked?.payload===payload&&checked.result.ticket===ticket?checked.result:undefined
  const granted=current?.status==="approved"&&current.gross===requested
  useEffect(()=>{
    let active=true
    let timer:ReturnType<typeof setTimeout>
    if(!ticket||!online||!payload){set(undefined);fail("");return}
    async function check(id:string){
      try{
        const result=await discountTicket(id,payload)
        if(!active||!sameLogin(login))return
        if(result.ticket!==id||result.gross!==(result.status==="approved"?requested:base))throw Error("El total cambió. Actualiza el pedido.")
        set({payload,result});fail("")
        if(result.status==="pending")timer=setTimeout(()=>check(id),15000)
      }catch(e){
        if(!active)return
        set(undefined);fail(e instanceof Error?e.message:"No se pudo verificar la autorización.")
      }
    }
    void check(ticket)
    return ()=>{active=false;clearTimeout(timer)}
  },[ticket,online,payload,attempt,login.key,base,requested])
  async function request(save:(id:string)=>Promise<boolean>){
    if(!online||!payload||sending||!sameLogin(login))return
    if(!confirm("¿Confirmas que esta venta se hará con factura y que revisaste las exclusiones? Se enviará el pedido a gerencia."))return
    send(true);fail("")
    try{
      if(requestId.current?.payload!==payload)requestId.current={payload,id:crypto.randomUUID()}
      const id=requestId.current.id
      const result=await discountTicket(id,payload,true)
      if(!sameLogin(login)||result.ticket!==id)return
      if(await save(id))requestId.current=undefined
      else await cancelDiscount(id)
    }catch(e){fail(e instanceof Error?e.message:"No se confirmó la solicitud.")}
    finally{send(false)}
  }
  async function verify(){
    if(!ticket)return true
    if(!online||!current||!payload||!sameLogin(login))return false
    const fresh=await discountTicket(ticket,payload)
    const valid=fresh.ticket===ticket&&fresh.status===current.status&&fresh.gross===current.gross&&sameLogin(login)
    if(!valid){set(undefined);retry(n=>n+1)}
    return valid
  }
  return {current,granted,error,sending,request,verify,refresh:()=>retry(n=>n+1)}
}

type Props={
  approval:ReturnType<typeof useInvoiceApproval>;ticket?:string;online:boolean;busy:boolean;locked:boolean
  lines:{label:string;rate:number;authorized:number}[];saving:number;enabled:boolean
  ask:()=>void;discard:()=>void
}
export function InvoiceApproval({approval:a,ticket,online,busy,locked,lines,saving,enabled,ask,discard}:Props){
  if(!lines.length&&!ticket)return null
  const state=a.current?.status
  const title=a.granted?"Gerencia aprobó · Solo con factura":state==="rejected"?"Gerencia rechazó la solicitud":
    ticket?state==="pending"?"Esperando a gerencia":"Autorización por verificar":"Tope del vendedor"
  return <aside className={"order-cap"+(a.granted?" granted":"")} aria-label="Tope del vendedor">
    <strong>{title}{!a.granted&&lines.length>0&&" · "+lines[0].authorized+"% aplicado"}</strong>
    {lines.map(line=><small key={line.label}>{line.label} · {a.granted?"Descuento del ":"Tramo del "}{line.rate}%</small>)}
    {!a.granted&&state!=="rejected"&&lines.length>0&&<small>Para aplicar el tramo superior se requiere factura y autorización de gerencia.</small>}
    {enabled&&!a.granted&&state!=="rejected"&&saving>0&&<small>Ahorro adicional con autorización · {clp(saving)}</small>}
    {a.granted&&!locked&&<small>Si cambias el pedido necesitarás una nueva autorización.</small>}
    {(!online&&(enabled||ticket))&&<small>Conéctate para solicitar o verificar el descuento.</small>}
    {a.error&&<small role="alert">{a.error}</small>}
    {!locked&&enabled&&!ticket&&<button className="btn-primary" disabled={busy||!online} onClick={ask}>
      {a.sending?"Enviando…":"Solicitar autorización"}</button>}
    {ticket&&!a.granted&&state!=="rejected"&&<div className="sales-actions">
      <button disabled={busy||!online} onClick={a.refresh}>Verificar estado</button>
      {!locked&&<button disabled={busy} onClick={discard}>Retirar solicitud</button>}
    </div>}
  </aside>
}
