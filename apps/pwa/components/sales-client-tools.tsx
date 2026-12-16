"use client"
import {DiscountTools} from "./sales-discounts"
import {CopyProduct} from "./sales-barcode"
import {whatsapp,ProductPhoto} from "./sales-dashboard"
import {useEffect,useState} from "react"
import {useField,profileKey} from "./sales-field-provider"
import {localPortfolio,units,suggestedMix,santiagoDay,fold} from "@/lib/sales-field"
import {read,save,sameLogin} from "@/lib/sales-storage"
import {ApiError,getSalesPortfolio,getSalesClientProfile,type SalesPortfolio,type SalesClientProfile,type SalesProductHistory} from "@/lib/api"

const money=(n:number|string|null)=>n==null?"Sin neto":new Intl.NumberFormat("es-CL",{style:"currency",currency:"CLP",maximumFractionDigits:0}).format(Number(n))
const fmt=(d:string|null)=>d?d.split("-").reverse().join("/"):"Sin compra registrada"
const field={width:"100%",minHeight:44,border:"1px solid var(--border)",borderRadius:12,padding:10,background:"var(--surface-2)",color:"var(--text)"}
export function SalesProfile({id,onBack}:{id:number;onBack:()=>void}){
  const {pack,login,choose,publications}=useField()
  const [cached,offline]=useState(false)
  const [tab,change]=useState("Resumen")
  const [gross,setGross]=useState(false)
  const [profile,setProfile]=useState<SalesClientProfile|null>(null)
  const [error,setError]=useState("")
  const [revision,setRevision]=useState(0)
  useEffect(()=>{
    const ctrl=new AbortController();setProfile(null);setError("")
    const key=pack&&profileKey(pack.catalog.seller,id)
    offline(false)
    async function load(){
      try{
        if(!navigator.onLine)throw Error()
        const result=await getSalesClientProfile(id,ctrl.signal)
        if(ctrl.signal.aborted||!login||!sameLogin(login))return
        setProfile(result)
        if(key)void save(login,key,result).catch(()=>{})
      }catch(e){
        if(ctrl.signal.aborted)return
        if(e instanceof ApiError&&e.status<500){setError(e.message);return}
        const copy=key&&login?await read<SalesClientProfile>(login,key).catch(()=>null):null
        if(ctrl.signal.aborted)return
        if(copy&&copy.date===pack?.catalog.date&&login&&sameLogin(login)){
          offline(true);setProfile(copy)
        }else setError("Ficha sin descargar. Reintenta con conexión.")
      }
    }
    void load()
    return ()=>ctrl.abort()
  },[id,revision,login,pack?.catalog.seller,pack?.catalog.date])
  const [now,tick]=useState(Date.now)
  useEffect(()=>{const timer=setInterval(()=>tick(Date.now()),30000);return ()=>clearInterval(timer)},[])
  const day=santiagoDay(new Date(now))
  const island=!!pack?.catalog.melinka.includes(id)||fold(profile?.client.city||"")==="melinka"
  const mix=profile&&pack&&profile.client.client_id===id?suggestedMix(profile,pack.catalog,publications,now):[]
  const actions=publications?.date===day?publications.strategies.filter(s=>s.starts_on<=day&&day<=s.ends_on):[]
  function products(rows:SalesProductHistory[]){
    return rows.length?rows.map(p=>{
      const entry=pack?.catalog.items.find(v=>v.id===p.variant_id)
      const age=now-Date.parse((island?entry?.island_at:entry?.route_at)||"")
      const grossPrice=age>=0&&age<86400000?(island?entry?.island_price:entry?.route_price):null
      return <article key={p.variant_id} style={{borderTop:"1px solid var(--border)",padding:"10px 0"}}>
      <CopyProduct code={entry?.bar_code}>
      <ProductPhoto url={p.photo}/><small className="muted">{p.product_type||"Tipo no disponible"}</small>
      <strong>{p.product_name||p.variant||"Producto sin nombre registrado"}</strong>{" "}{p.variant}
      <small title={p.sku||""} className="muted">{p.purchases} {p.purchases===1?"compra":"compras"} · {Number(p.units).toLocaleString("es-CL")} un. · {fmt(p.last_purchase)}</small>
      <small>{p.units_per_box?p.units_per_box+" un./caja · ":""}{cached||p.available==null?"Stock por confirmar":units(p.available,p.units_per_box)+" BC"}{grossPrice!=null?(island?" · Melinka":" · Ruta Facturas")+" bruto "+money(grossPrice):" · Precio por confirmar"}</small>
      </CopyProduct>
    </article>}):<p className="muted">No hay productos que cumplan este criterio en el historial consultado.</p>
  }
  return <div style={{display:"grid",gap:12}}>
    <button className="btn btn-ghost" onClick={onBack}>← Volver</button>
    {error?<section className="card"><p role="alert">{error}</p><button className="btn" onClick={()=>setRevision(v=>v+1)}>Reintentar</button></section>:null}
    {!profile&&!error?<section className="card">Consultando historial…</section>:null}
    {profile?<><section className="card">
      <p className="module-picker-kicker">Mi cartera · ficha comercial</p>
      <h2>{profile.client.display_name}</h2><p className="muted">{profile.client.city}</p>
      {cached&&<p className="field-notice">Ficha descargada · Precios de referencia</p>}
      <div className="sales-actions">
      {pack?.portfolio.items.some(c=>c.client_id===id)&&<button onClick={()=>{choose(id);location.hash="catalog"}}>Catálogo</button>}
      {profile.client.phone?<a className="btn btn-ghost" href={"tel:"+profile.client.phone.replace(/[^+\d]/g,"")}>Llamar cliente</a>:null}
      {whatsapp(profile.client.phone)&&<a className="btn" href={whatsapp(profile.client.phone)} target="_blank" rel="noreferrer">WhatsApp</a>}</div>
      <div className="sales-actions">{["Resumen","Productos","Documentos","Gestiones"].map(k=><button key={k} aria-pressed={tab===k} onClick={()=>change(k)}>{k}</button>)}</div>
      {tab==="Resumen"&&<>
      <section style={{marginTop:16,display:"grid",gap:10}}>
        <h2>Mix sugerido</h2>
        {profile.client.client_id===id&&actions.filter(a=>a.policy).map(a=>
          <DiscountTools key={[id,a.id,a.revision,day,profile.stats.last_purchase].join(":")} action={a} day={day} profile={profile}/>)}
        {mix.length?<small className="muted">{island?"Melinka":"Ruta Facturas"} · Bruto por unidad · Stock de referencia BC</small>:
          <small className="muted">Sin sugerencias con historial, precio y stock recientes. Revisa Productos o actualiza el catálogo.</small>}
        {mix.map(({product:p,reason,stock,gross})=><article key={p.id} style={{borderTop:"1px solid var(--border)",paddingTop:10}}>
          <CopyProduct code={p.bar_code}>
            <ProductPhoto url={p.photo}/>
            <small style={{display:"block",color:"#ffa3b4"}}>{reason}</small>
            <strong>{p.name}</strong>{" "}{p.description}
            <small style={{display:"block"}}>{money(gross)} · {units(stock,p.units_per_box)} BC</small>
          </CopyProduct>
        </article>)}
        {actions.length>0&&<><h3>Estrategias de tu ruta</h3>
          <small className="muted">Revisa las condiciones antes de ofrecer un descuento. Los precios del mix son de lista.</small>
          {actions.map(a=><details key={a.id} style={{background:"var(--surface-2)",borderRadius:12,padding:12,overflowWrap:"anywhere"}}>
            <summary style={{cursor:"pointer"}}>{a.highlighted?"★ ":""}{a.title} · Hasta {fmt(a.ends_on)}</summary>
            <p style={{whiteSpace:"pre-wrap"}}>{a.description}</p>
            {a.flyer&&<img src={a.flyer} alt={a.title} style={{width:"100%",maxHeight:550,objectFit:"contain"}}/>}
          </details>)}</>}
      </section>
      <div style={{marginTop:14,padding:16,borderRadius:16,background:"linear-gradient(125deg,#50132c,#27141e)",color:"white"}}>
        <div style={{display:"flex",flexWrap:"wrap",alignItems:"center",justifyContent:"space-between",gap:8}}>
          <strong>Últimos 30 días</strong>
          <div style={{display:"flex",padding:3,borderRadius:30,background:"rgba(0,0,0,.25)"}}>
          {[false,true].map(b=><button key={String(b)} aria-pressed={gross===b} onClick={()=>setGross(b)}
            style={{background:gross===b?"white":"transparent",color:gross===b?"#56132b":"white",border:0,borderRadius:25,padding:"10px 16px",fontWeight:650}}>{b?"Bruto":"Neto"}</button>)}</div>
        </div>
        <p style={{fontSize:"clamp(1.5rem,7vw,2rem)",fontWeight:750,margin:"16px 0 2px",fontVariantNumeric:"tabular-nums"}}>{!profile.coverage.recent_complete&&Number(gross?profile.stats.gross_30d:profile.stats.net_30d)===0?"Por confirmar":money(gross?profile.stats.gross_30d:profile.stats.net_30d)}</p>
        <span>Venta {gross?"bruta":"neta"} después de NC</span>
        <div style={{borderTop:"1px solid #ffffff35",paddingTop:12,marginTop:14,fontSize:14}}>
          {profile.stats.purchases_30d} {profile.stats.purchases_30d===1?"documento":"documentos"} de venta · {profile.stats.credits_30d} NC por {money(gross?profile.stats.credit_gross_30d:profile.stats.credit_net_30d)}
        </div>
        <p style={{fontSize:13,color:"#ffdebb",marginBottom:0}}>{profile.coverage.recent_complete?"Hasta ayer":"Monto parcial · faltan días"}</p>
      </div>
      <div className="meta-row"><span>Última compra registrada</span><strong>{fmt(profile.stats.last_purchase)}</strong></div>
      <div className="meta-row"><span>Días desde esa compra</span><strong>{profile.stats.days_without_purchase??"—"}</strong></div>
      <p className="muted">Bodega Central · Desde {fmt(profile.history_from)} · {profile.coverage.closed}/{profile.coverage.expected} días disponibles. Incluye las compras del cliente con otros vendedores.</p>
      {profile.coverage.comparison_complete&&profile.stats.decline!=null&&<p>Variación neta frente a los 30 días anteriores · {money(-profile.stats.decline)}</p>}
      {profile.client.observations?<p>{profile.client.observations}</p>:null}</>}
    </section>
    {tab==="Productos"&&<section className="card"><h2>Para recuperar</h2><p className="muted">{profile.coverage.recent_complete?"Productos de al menos dos documentos de venta sin compra registrada en 30 días.":"Historial reciente incompleto. Revisa las compras registradas más abajo."}</p>{profile.coverage.recent_complete&&products(profile.not_recent)}</section>}
    {tab==="Productos"&&<section className="card"><h2>Productos habituales</h2><p className="muted">Unidades facturadas en los últimos 180 días, sin descontar devoluciones.</p>{products(profile.habitual.filter(p=>p.purchases>1))}
    <h2>Una compra registrada</h2>{products(profile.habitual.filter(p=>p.purchases===1))}</section>}
    {tab==="Gestiones"&&<section className="card"><h2>Últimas gestiones</h2>{profile.history?.length?profile.history.map((h,i)=><article key={i}>
      <b>{fmt(h.day)} · {h.channel==="terreno"?(h.status==="done"?"Visitado":"No visitado"):(h.status==="done"?"Contactado":"No contactado")}</b>
      <p>{[h.reason,h.note].filter(Boolean).join(" · ")}</p></article>):<p>Sin gestiones visibles.</p>}</section>}
    {tab==="Documentos"&&<section className="card"><h2>Últimos documentos</h2>
      <p className="muted">Montos {gross?"brutos":"netos"} · Las notas de crédito se descuentan en su fecha de emisión.</p>
      {profile.recent_purchases.length?profile.recent_purchases.map((p,i)=>{
        const credit=p.document_type_id===9
        const amount=gross?p.amount:p.net
        return <div className="meta-row" key={i}><span>{credit?"Nota de crédito":p.document_type_id===6?"Factura":"Boleta"} {p.number??""}<br/><small className="muted">{fmt(p.purchase_date)}</small></span>
          <strong style={{fontVariantNumeric:"tabular-nums"}}>{money(credit&&amount!=null?-Number(amount):amount)}</strong></div>
      }):<p className="muted">Sin documentos en la ventana consultada.</p>}
    </section>}</>:null}
  </div>
}
export function SalesClientTools({onBack,recover=false}:{onBack:()=>void;recover?:boolean}){
  const {pack}=useField()
  const [sort,order]=useState(recover?"value":"oldest")
  const [mode,setMode]=useState<"all"|"inactive"|"no_history"|"no_geo"|"no_phone">(recover?"inactive":"all")
  const [q,setQ]=useState("")
  const [search,setSearch]=useState("")
  const [offset,setOffset]=useState(0)
  const [data,setData]=useState<SalesPortfolio|null>(null)
  const [error,setError]=useState("")
  const [selected,setSelected]=useState<number|null>(null)
  const [revision,setRevision]=useState(0)
  useEffect(()=>{
    const ctrl=new AbortController();setData(null);setError("")
    if(pack&&(!(mode==="no_geo"||mode==="no_phone")||pack.portfolio.items.every(c=>typeof c[mode]==="boolean"))){
      try{setData(localPortfolio(pack.portfolio,mode,search,offset,sort))}
      catch{setError("Faltan cierres para comparar. Elige otro orden.")}
      return
    }
    void getSalesPortfolio(mode,search,offset,ctrl.signal,sort).then(v=>{if(!ctrl.signal.aborted)setData(v)}).catch(e=>{if(!ctrl.signal.aborted)setError(e instanceof Error?e.message:"Cartera no disponible.")})
    return ()=>ctrl.abort()
  },[mode,search,offset,revision,sort,pack])
  if(selected!=null)return <SalesProfile id={selected} onBack={()=>setSelected(null)}/>
  return <div style={{display:"grid",gap:12}}>
    <button className="btn btn-ghost" onClick={onBack}>← Mi jornada</button>
    <section className="card" style={{display:"grid",gap:10}}>
      <p className="module-picker-kicker">Herramientas comerciales</p><h2>{recover?"Recuperar clientes":"Mi cartera"}</h2>
      <div style={{display:"flex",flexWrap:"wrap",gap:8}}>
      {([["inactive","30+ días"],["all","Todos"],["no_history","Sin historial"]] as const).map(([k,label])=><button key={k} aria-pressed={mode===k} className={mode===k?"btn btn-primary":"btn"} onClick={()=>{setMode(k);setOffset(0)}}>{label}</button>)}
      </div>
      {!recover&&<div className="sales-actions">{([["no_geo","Sin georreferencia"],["no_phone","Sin teléfono"]] as const).map(([k,label])=><button key={k} aria-pressed={mode===k} onClick={()=>{setMode(k);setOffset(0)}}>{label}</button>)}</div>}
      <select aria-label="Orden de cartera" value={sort} onChange={e=>{order(e.target.value);setOffset(0)}}>
        <option value="oldest">Más días sin compra</option><option value="value">Mayor neto histórico</option>
        <option value="city">Sector</option><option value="drop">Mayor caída · 30 días</option>
      </select>
      <form onSubmit={e=>{e.preventDefault();setSearch(q.trim());setOffset(0);setRevision(v=>v+1)}} style={{display:"flex",gap:8}}>
        <input style={{...field,flex:1}} value={q} maxLength={100} onChange={e=>setQ(e.target.value)} placeholder="Nombre o comuna" aria-label="Buscar cliente"/><button className="btn" type="submit">Buscar</button>
      </form>
      <p className="muted">Bodega Central · Últimos 180 días. {data&&<>Conciliados {data.coverage.closed} de {data.coverage.expected} días cerrados. Hasta ayer.</>}</p>
      {error?<><p role="alert">{error}</p><button className="btn" onClick={()=>setRevision(v=>v+1)}>Reintentar</button></>:null}
      {!data&&!error?<p>Consultando clientes…</p>:null}
      {data?<>{data.coverage.closed<data.coverage.expected&&<div role="status" className="banner">Carga parcial. Confirma la última compra antes de contactar al cliente.</div>}{!data.items.length?<p className="muted">No hay clientes en este filtro.</p>:null}
      {data.items.map(c=><article key={c.client_id} style={{border:"1px solid var(--border)",borderRadius:12,padding:12,background:"var(--surface-2)"}}>
        <strong>{c.display_name}</strong><p className="muted">{c.city||"Sin comuna"} · {c.days_without_purchase==null?"Sin registro en 180 días":c.days_without_purchase+" días desde última registrada"}</p>
        {data.coverage.closed===data.coverage.expected&&c.days_without_purchase!=null&&<small className="sales-ok">{c.days_without_purchase>=90?"Recuperar":c.days_without_purchase>=60?"Inactivo":c.days_without_purchase>=30?"En riesgo":c.days_without_purchase>=15?"Seguimiento":"Activo"}</small>}
        {(c.no_geo||c.no_phone)&&<p className="muted">{[c.no_geo?"Sin georreferencia":"",c.no_phone?"Sin teléfono":""].filter(Boolean).join(" · ")}</p>}
        {c.last_purchase&&<div className="meta-row"><span>Última venta · {fmt(c.last_purchase)}</span><strong>{money(c.last_net)}</strong></div>}
        {c.net_history!=null&&<div className="meta-row"><span>Neto registrado · 180 días</span><strong>{money(c.net_history)}</strong></div>}
        {sort==="drop"&&c.decline!=null&&<p>Variación neta · {money(-c.decline)}</p>}
        <div className="meta-row"><span>Neto con NC · 30 días</span><strong>{!data.coverage.recent_complete&&Number(c.net_30d)===0?"Por confirmar":money(c.net_30d)}</strong></div>
        <button className="btn btn-primary btn-compact" onClick={()=>{setSelected(c.client_id);window.scrollTo(0,0)}}>Ver ficha</button>
      </article>)}
      <div style={{display:"flex",justifyContent:"space-between",gap:8}}>
        <button className="btn" disabled={!offset} onClick={()=>setOffset(n=>Math.max(0,n-100))}>Anterior</button>
        <button className="btn" disabled={!data.has_more} onClick={()=>setOffset(n=>n+100)}>Siguiente</button>
      </div></>:null}
    </section>
  </div>
}
