"use client"
import type {ReactNode} from "react"
import type {SalesOpportunity} from "@/lib/api"
import {volumeChange} from "@/lib/sales-guide"
import {useField} from "./sales-field-provider"
import {clp} from "./sales-dashboard"

type Props={
  item?:SalesOpportunity
  question?:boolean
  children?:ReactNode
}

// Keep the evidence accessible without unfolding the whole sales guide.
// The same summary works offline, even without the long 180-day profile.
export function GuideIntro({item,question,children}:Props){
  const {opportunities}=useField()
  if(!item&&!children)return null
  const products=item?.products??[]
  const drop=item?.risk&&item.before_net>0?Math.round(100*(1-item.recent_net/item.before_net)):null
  const first=products[0]
  return <div className="guide-intro">
    {item&&<details className="guide-changes">
      <summary>
        <strong>{drop!=null?"Neto −"+drop+"%":products.length===1?"1 producto en baja":products.length+" productos en baja"}</strong>
        {" · 28 días · Ver cambios"}
      </summary>
      <small className="muted">28 días anteriores → últimos 28 días hasta {opportunities?.through.split("-").reverse().join("/")}</small>
      <p><b>{clp(item.before_net)} → {clp(item.recent_net)}</b> netos</p>
      <small>Días de compra · {item.before_days} → {item.recent_days}{item.sustained&&" · Caída frente a ambos períodos previos"}</small>
      {!!products.length&&<ul>{products.map(p=><li key={p.variant_id}>
        <strong>{p.name} · {p.description}</strong>
        <small>{p.status==="lost"?"Sin recompra":"Bajó el volumen"} · {volumeChange(p)}</small>
      </li>)}</ul>}
      {opportunities?.supplementary_complete===false&&<small className="muted">Cifras preliminares. Faltan cierres de boletas manuales o vales.</small>}
    </details>}
    {children}
    {item&&question&&!children&&<p>{first?
      <>“¿Cómo va la venta de {first.name} {first.description}? ¿Todavía te queda o cambiaste de formato?”</>:
      <>“¿Cómo han estado las ventas? ¿Qué te está faltando reponer?”</>}</p>}
    {item&&opportunities?.orders_complete===false&&<small className="sales-amber">Confirma en Bsale si ya hay pedido de hoy.</small>}
  </div>
}
