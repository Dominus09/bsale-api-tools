"use client"
import {useEffect,useState} from "react"
import {getSalesPortfolio,getSalesClientProfile,type SalesPortfolio,type SalesClientProfile,type SalesProductHistory} from "@/lib/api"

const money=(n:number|string)=>new Intl.NumberFormat("es-CL",{style:"currency",currency:"CLP",maximumFractionDigits:0}).format(Number(n))
const fmt=(d:string|null)=>d?d.split("-").reverse().join("/"):"Sin compra registrada"
const field={width:"100%",minHeight:44,border:"1px solid var(--border)",borderRadius:12,padding:10,background:"var(--surface-2)",color:"var(--text)"}
export function SalesProfile({id,onBack}:{id:number;onBack:()=>void}){
  const [profile,setProfile]=useState<SalesClientProfile|null>(null)
  const [error,setError]=useState("")
  const [revision,setRevision]=useState(0)
  useEffect(()=>{
    const ctrl=new AbortController();setProfile(null);setError("")
    void getSalesClientProfile(id,ctrl.signal).then(p=>{if(!ctrl.signal.aborted)setProfile(p)}).catch(e=>{if(!ctrl.signal.aborted)setError(e instanceof Error?e.message:"Historial no disponible.")})
    return ()=>ctrl.abort()
  },[id,revision])
  function products(rows:SalesProductHistory[]){
    return rows.length?rows.map(p=><article key={p.variant_id} style={{borderTop:"1px solid var(--border)",padding:"10px 0"}}>
      <p className="muted">{p.product_type||"Tipo no disponible"}</p>
      <strong>{p.product_name||p.variant||"Producto sin nombre registrado"}</strong>
      {p.variant?<p>{p.variant}</p>:null}
      <p className="muted">{p.sku||"SKU "+p.variant_id} · {p.purchases} compras · {Number(p.units).toLocaleString("es-CL")} un.</p>
      <p className="muted">Última compra: {fmt(p.last_purchase)}</p>
    </article>):<p className="muted">No hay productos que cumplan este criterio en el historial consultado.</p>
  }
  return <div style={{display:"grid",gap:12}}>
    <button className="btn btn-ghost" onClick={onBack}>← Volver</button>
    {error?<section className="card"><p role="alert">{error}</p><button className="btn" onClick={()=>setRevision(v=>v+1)}>Reintentar</button></section>:null}
    {!profile&&!error?<section className="card">Consultando historial…</section>:null}
    {profile?<><section className="card">
      <p className="module-picker-kicker">Mi cartera · ficha comercial</p>
      <h2>{profile.client.display_name}</h2><p className="muted">{profile.client.city}</p>
      {profile.client.phone?<a className="btn btn-ghost" href={"tel:"+profile.client.phone.replace(/[^+\d]/g,"")}>Llamar cliente</a>:null}
      <div className="meta-row"><span>Última compra registrada</span><strong>{fmt(profile.stats.last_purchase)}</strong></div>
      <div className="meta-row"><span>Días sin compra registrada</span><strong>{profile.stats.days_without_purchase??"—"}</strong></div>
      <div className="meta-row"><span>Facturas y boletas (30 días)</span><strong>{profile.stats.purchases_30d}</strong></div>
      <div className="meta-row"><span>Monto facturado (30 días)</span><strong>{money(profile.stats.billed_30d)}</strong></div>
      <p className="muted">Datos Bsale sincronizados · desde {fmt(profile.history_from)}. No incluye notas de crédito en estos montos.</p>
      {profile.client.observations?<p>{profile.client.observations}</p>:null}
    </section>
    <section className="card"><h2>Qué ofrecer</h2><p className="muted">Productos comprados al menos dos veces, sin compra registrada en los últimos 30 días. Sugerencias a revisar, no ventas perdidas confirmadas.</p>{products(profile.not_recent)}</section>
    <section className="card"><h2>Productos habituales</h2><p className="muted">Ordenados por número de documentos de compra en 180 días.</p>{products(profile.habitual)}</section>
    <section className="card"><h2>Últimas compras</h2>{profile.recent_purchases.length?profile.recent_purchases.map((p,i)=><div className="meta-row" key={i}><span>{fmt(p.purchase_date)} · {p.document_type_id===6?"Factura":"Boleta"} {p.number??""}</span><strong>{money(p.amount)}</strong></div>):<p className="muted">Sin documentos en la ventana consultada.</p>}</section></>:null}
  </div>
}
export function SalesClientTools({onBack}:{onBack:()=>void}){
  const [mode,setMode]=useState<"all"|"inactive"|"no_history">("inactive")
  const [q,setQ]=useState("")
  const [search,setSearch]=useState("")
  const [offset,setOffset]=useState(0)
  const [data,setData]=useState<SalesPortfolio|null>(null)
  const [error,setError]=useState("")
  const [selected,setSelected]=useState<number|null>(null)
  const [revision,setRevision]=useState(0)
  useEffect(()=>{
    const ctrl=new AbortController();setData(null);setError("")
    void getSalesPortfolio(mode,search,offset,ctrl.signal).then(v=>{if(!ctrl.signal.aborted)setData(v)}).catch(e=>{if(!ctrl.signal.aborted)setError(e instanceof Error?e.message:"Cartera no disponible.")})
    return ()=>ctrl.abort()
  },[mode,search,offset,revision])
  if(selected!=null)return <SalesProfile id={selected} onBack={()=>setSelected(null)}/>
  return <div style={{display:"grid",gap:12}}>
    <button className="btn btn-ghost" onClick={onBack}>← Mi jornada</button>
    <section className="card" style={{display:"grid",gap:10}}>
      <p className="module-picker-kicker">Herramientas comerciales</p><h2>Mi cartera</h2>
      <div style={{display:"flex",flexWrap:"wrap",gap:8}}>
      {([["inactive","30+ días sin compra"],["all","Todos"],["no_history","Sin historial 180 días"]] as const).map(([k,label])=><button key={k} aria-pressed={mode===k} className={mode===k?"btn btn-primary":"btn"} onClick={()=>{setMode(k);setOffset(0)}}>{label}</button>)}
      </div>
      <form onSubmit={e=>{e.preventDefault();setSearch(q.trim());setOffset(0);setRevision(v=>v+1)}} style={{display:"flex",gap:8}}>
        <input style={field} value={q} maxLength={100} onChange={e=>setQ(e.target.value)} placeholder="Buscar nombre o comuna" aria-label="Buscar cliente"/><button className="btn" type="submit">Buscar</button>
      </form>
      <p className="muted">Cartera activa del rutero. Compras registradas en Bsale sincronizado, últimos 180 días; sin registro no significa que nunca haya comprado.</p>
      {error?<><p role="alert">{error}</p><button className="btn" onClick={()=>setRevision(v=>v+1)}>Reintentar</button></>:null}
      {!data&&!error?<p>Consultando clientes…</p>:null}
      {data?<>{!data.items.length?<p className="muted">No hay clientes en este filtro.</p>:null}
      {data.items.map(c=><article key={c.client_id} style={{border:"1px solid var(--border)",borderRadius:12,padding:12,background:"var(--surface-2)"}}>
        <strong>{c.display_name}</strong><p className="muted">{c.city||"Sin comuna"} · {c.days_without_purchase==null?"Sin registro en 180 días":c.days_without_purchase+" días sin compra"}</p>
        <p>Última compra: {fmt(c.last_purchase)}</p><button className="btn btn-primary btn-compact" onClick={()=>setSelected(c.client_id)}>Ver qué compraba</button>
      </article>)}
      <div style={{display:"flex",justifyContent:"space-between",gap:8}}>
        <button className="btn" disabled={!offset} onClick={()=>setOffset(n=>Math.max(0,n-100))}>Anterior</button>
        <button className="btn" disabled={!data.has_more} onClick={()=>setOffset(n=>n+100)}>Siguiente</button>
      </div></>:null}
    </section>
  </div>
}
