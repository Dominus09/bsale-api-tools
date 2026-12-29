"use client"

import {useEffect,useState} from "react"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders} from "@/lib/api"
import {ContactInbox} from "./contact-inbox"

type Seller={code:string;name:string}
type Row={id:number;name:string;rut:string|null;city:string|null;phone:string;verified:boolean;geo:boolean;pending:boolean;seller:string;days:number|null;last:string|null;net:number|null}
type Coverage={closed:number;expected:number;recent_complete:boolean}
type Product={price_gross?:number|null;available?:number|null;variant_id:number;product_type:string;product_name:string;variant:string;sku:string;last_units:number;last_paid:number|null;last_purchase:string}
type Profile={
  client:{address:string;dia_atencion:string;dia_extra:string;tipo_atencion:string;display_name:string;city:string;rut:string;observations:string;updated:string;pending:boolean;seller:string;contact:{
    phone:string;alternate:string;person:string;schedule:string;note:string;lat:number|null;lon:number|null;verified:boolean;whatsapp:string}}
  stats:{net_history:number|null;net_30d:number|null;last_purchase:string;purchases_180d:number}
  recent_purchases:{purchase_date:string;document_type_id:number;number:number;net:number|null}[]
  history:{day:string;channel:string;status:string;reason:string;note:string}[]
  habitual:Product[];not_recent:Product[];coverage:Coverage
}
const money=(n:number|null)=>n==null?"—":"$"+Math.round(n).toLocaleString("es-CL")
const date=(s:string|null)=>s?s.slice(0,10).split("-").reverse().join("/"):"Sin compra registrada"
const clean=(s:string)=>s.normalize("NFD").replace(/[\u0300-\u036f.\s+-]/g,"").toLowerCase()
const style="rounded-lg border bg-background px-3 py-2 text-sm"
const chip=(active:boolean)=>style+(active?" bg-rose-500/10 border-rose-600 text-rose-700 dark:text-rose-300":" hover:bg-muted")
function useData<T>(suffix:string){
  const [data,set]=useState<T>(),[error,fail]=useState(""),[version,retry]=useState(0)
  useEffect(()=>{
    const c=new AbortController()
    set(undefined);fail("")
    fetch(getApiBaseUrl()+"/distribuidora/sales-management/portfolio"+suffix,{headers:getAuthHeaders(),cache:"no-store",signal:c.signal})
      .then(async r=>{const result=await r.json();if(!r.ok)throw Error(result.detail||"No disponible")
        if(!c.signal.aborted)set(result)})
      .catch(e=>{if(!c.signal.aborted)fail(e.message)})
    return ()=>c.abort()
  },[suffix,version])
  return {data,status:error?<p role="alert">{error} <button className={style} onClick={()=>retry(n=>n+1)}>Reintentar</button></p>:<p role="status">Consultando cartera…</p>}
}

export function Detail({id,sellers}:{id:number;sellers:Seller[]}){
  const {data:p,status}=useData<Profile>("/"+id)
  const [tab,select]=useState("Compras")
  if(!p)return status
  const c=p.client,a=c.contact,s=p.stats
  const products=tab==="Habituales"?p.habitual:p.not_recent
  const wa=a.whatsapp==="phone"?a.phone:a.whatsapp==="alternate"?a.alternate:""
  return <div className="space-y-4 text-sm">
    <div><h2 className="text-xl font-bold">{c.display_name}</h2>
      <p className="text-muted-foreground">RUT {c.rut||"pendiente"} · {c.city} · {sellers.find(v=>v.code===c.seller)?.name||c.seller}</p></div>
    <div className="space-y-2 rounded-xl bg-muted/50 p-4">
      {c.address&&<div className="font-medium">{c.address}</div>}
      <p>{[c.tipo_atencion==="telefonico"?"Atención telefónica":c.tipo_atencion==="terreno"?"Visita presencial":c.tipo_atencion,c.dia_atencion,c.dia_extra].filter(Boolean).join(" · ")}</p>
      <strong>{a.person||"Contacto por completar"}</strong> {a.schedule}
      <div className="flex flex-wrap gap-3">{[a.phone,a.alternate].filter(Boolean).map(n=><a className="underline" key={n} href={"tel:+56"+n}>+56 {n}</a>)}
      {a.phone?<span className={a.verified?"text-emerald-600":"text-amber-600"}>{a.verified?"Confirmado":"Por verificar"}</span>:"Sin teléfono"}
      {wa&&<a className="underline" target="_blank" rel="noreferrer" href={"https://wa.me/56"+wa}>WhatsApp ↗</a>}</div>
      {a.lat!=null&&a.lon!=null?<a className="underline" target="_blank" rel="noreferrer" href={"https://www.google.com/maps?q="+a.lat+","+a.lon}>Ver ubicación ↗</a>:"Sin ubicación"}
      {c.updated&&<p className="text-xs text-muted-foreground">Contacto actualizado el {new Date(c.updated).toLocaleDateString("es-CL",{timeZone:"America/Santiago"})}</p>}
      {c.pending&&<p className="text-amber-600">Cambio pendiente de pasar a Bsale</p>}
      {c.observations&&<p>{c.observations}</p>}{a.note&&<p>{a.note}</p>}
    </div>
    <div className="grid grid-cols-2 gap-3">
      <div>Última compra<b className="block">{date(s.last_purchase)}</b></div>
      <div>Neto en 30 días<b className="block">{money(s.net_30d)}</b></div>
      <div>Compras en 180 días<b className="block">{s.purchases_180d}</b></div>
      <div>Neto en 180 días<b className="block">{money(s.net_history)}</b></div>
    </div>
    <div className="flex gap-1 flex-wrap">{["Compras","Habituales","Sin recompra","Gestiones"].map(x=><button className={chip(tab===x)} key={x} onClick={()=>select(x)}>{x}</button>)}</div>
    {tab==="Compras"?p.recent_purchases.length?p.recent_purchases.map((r,i)=><div key={i} className="flex justify-between border-b pb-2"><div>{({1:"Boleta",6:"Factura",9:"Nota de crédito"} as Record<number,string>)[r.document_type_id]} #{r.number}<div className="text-muted-foreground">{date(r.purchase_date)}</div></div><b>{r.document_type_id===9&&r.net!=null?"−":""}{money(r.net)} neto</b></div>):"Sin documentos en el período.":
    tab==="Gestiones"?p.history.length?p.history.map((r,i)=><div className="border-b pb-2" key={i}><b>{date(r.day)} · {r.channel==="terreno"?(r.status==="done"?"Visitado":"Sin visita"):(r.status==="done"?"Contactado":"Sin contacto")}</b><p>{r.reason} {r.note}</p></div>):"Sin gestiones registradas.":
    tab==="Sin recompra"&&!p.coverage.recent_complete?"Faltan cierres para confirmar los últimos 30 días.":
    <>{tab==="Sin recompra"&&<p>Compró al menos dos veces y lleva más de 30 días sin repetir.</p>}
      {!products.length&&<p>Sin productos para este filtro.</p>}
      {products.map(r=><div className="border-b pb-2" key={r.variant_id}><b>{[r.product_type,r.product_name,r.variant].filter(Boolean).join(" · ")||r.sku||r.variant_id}</b>
        <p>{date(r.last_purchase)} · {r.last_units} un. {r.last_paid!=null&&"a "+money(r.last_paid)+" c/u"}</p>
        <small className="text-muted-foreground">{r.price_gross!=null?"Lista actual "+money(r.price_gross)+" c/u":"Precio por verificar"} · {r.available!=null?(r.available>0?r.available+" un. en BC":"Agotado en BC"):"Stock por verificar"}</small></div>)}</>}
    <small>BC · Hasta ayer · {p.coverage.closed}/{p.coverage.expected} días conciliados</small>
  </div>
}
function Directory({sellers}:{sellers:Seller[]}){
  const {data,status}=useData<{items:Row[];coverage:Coverage}>("")
  const [q,query]=useState(""),[seller,filter]=useState(""),[mode,select]=useState("Todos"),[limit,more]=useState(50)
  const [id,open]=useState<number>()
  if(!data)return status
  const rows=data.items.filter(r=>(!seller||seller===r.seller)&&[r.name,r.city,r.rut,r.id,r.phone,r.phone?"56"+r.phone:null].some(v=>v&&clean(String(v)).includes(clean(q))))
  const filters:Record<string,(r:Row)=>boolean>={
    "Todos":()=>true,"30+ días":r=>r.days!=null&&r.days>=30,"Sin compras":r=>r.days==null,
    "Sin teléfono":r=>!r.phone,"Por verificar":r=>!!r.phone&&!r.verified,"Sin ubicación":r=>!r.geo,"Pendiente Bsale":r=>r.pending
  }
  const list=rows.filter(filters[mode])
  const reset=()=>{open(undefined);more(50)}
  return <div className="space-y-3 text-sm">
    <div className="flex flex-wrap gap-2">
      <input className={style+" min-w-0 flex-auto"} type="search" placeholder="Nombre, RUT, comuna, teléfono o código" aria-label="Buscar cliente" value={q} onChange={e=>{query(e.target.value);reset()}}/>
      <select className={style} aria-label="Vendedor" value={seller} onChange={e=>{filter(e.target.value);reset()}}><option value="">Todos los vendedores</option>{sellers.map(s=><option key={s.code} value={s.code}>{s.name}</option>)}</select>
    </div>
    <div className="flex flex-wrap gap-2">{Object.entries(filters).map(([label,test])=><button key={label} className={chip(mode===label)} onClick={()=>{select(label);reset()}}>{label} · {rows.filter(test).length}</button>)}</div>
    <p className="text-xs text-muted-foreground">BC · Últimos 180 días hasta ayer · {data.coverage.closed}/{data.coverage.expected} días conciliados. {data.coverage.closed<data.coverage.expected&&"Historial parcial. Puede haber compras pendientes de carga."}</p>
    <div className="grid gap-4 lg:grid-cols-2">
      <div className={"rounded-xl border bg-card max-h-[66vh] overflow-auto "+(id?"hidden lg:block":"")}>
        {list.slice(0,limit).map(r=><button key={r.id} onClick={()=>open(r.id)} className={"grid w-full gap-2 grid-cols-[1fr_auto] text-left p-4 border-b hover:bg-muted "+(r.id===id?"bg-rose-500/10":"")}>
          <div><b>{r.name}</b><p className="text-muted-foreground">{r.city} · {sellers.find(s=>s.code===r.seller)?.name||r.seller}</p><small>RUT {r.rut||"pendiente"}</small></div>
          <div className="text-right"><b>{money(r.net)}</b><p>{r.days==null?"Sin registro":"Hace "+r.days+" días"}</p><small className={r.verified?"text-emerald-600":"text-amber-600"}>{r.verified?"✓ Confirmado":r.phone?"Por verificar":"Sin teléfono"}</small></div>
        </button>)}
        {!list.length&&<p className="p-5">Sin coincidencias. Prueba otro filtro.</p>}
        {list.length>limit&&<button className="p-4 font-semibold" onClick={()=>more(limit+50)}>Ver más clientes</button>}
      </div>
      <aside className="min-w-0 p-5 border rounded-xl bg-card lg:max-h-[66vh] lg:overflow-auto">
        {id?<><button className="mb-4 text-rose-600" onClick={()=>open(undefined)}>← Volver al listado</button><Detail key={id} id={id} sellers={sellers}/></>:<><h2 className="font-semibold">Ficha del cliente</h2><p className="text-muted-foreground">Elige un cliente para revisar sus compras, productos, teléfonos y gestiones.</p></>}
      </aside>
    </div>
  </div>
}
export function Portfolio({sellers,children,inbox}:{sellers:Seller[];children:React.ReactNode;inbox:boolean}){
  const [tab,select]=useState(inbox?"Cambios para Bsale":"Clientes")
  return <div className="space-y-4">
    <div className="flex flex-wrap gap-2">{["Clientes","Cambios para Bsale","Análisis de Quellón"].map(t=><button key={t} className={chip(tab===t)} onClick={()=>select(t)}>{t}</button>)}</div>
    {tab==="Clientes"?<Directory sellers={sellers}/>:tab==="Cambios para Bsale"?<ContactInbox view="changes"/>:children}
  </div>
}
