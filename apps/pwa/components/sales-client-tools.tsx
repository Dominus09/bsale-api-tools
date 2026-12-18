"use client"
import {ContactButton} from "./sales-contacts"
import {ContactContext,contactWhatsapp} from "./use-sales-contacts"
import {SalesGuide} from "./sales-guide"
import {DiscountTools,ProductQuote} from "./sales-discounts"
import {buildAddressSearchUrl,buildGoogleMapsNavigation} from "@/lib/navigation"
import {SalesIcon} from "./sales-navigation"
import {CopyProduct} from "./sales-barcode"
import {whatsapp,ProductPhoto} from "./sales-dashboard"
import {useContext,useEffect,useLayoutEffect,useRef,useState} from "react"
import {useField} from "./sales-field-provider"
import {formatRutDisplay} from "@/lib/format-rut"
import {netTrend,localPortfolio,santiagoDay,fold} from "@/lib/sales-field"
import {StockBadge} from "./sales-stock"
import {useSalesProfile} from "./use-sales-profile"
import {getSalesPortfolio,type SalesPortfolio,type SalesProductHistory} from "@/lib/api"

const money=(n:number|string|null)=>n==null?"Sin neto":new Intl.NumberFormat("es-CL",{style:"currency",currency:"CLP",maximumFractionDigits:0}).format(Number(n))
const fmt=(d:string|null)=>d?d.split("-").reverse().join("/"):"Sin compra registrada"
const field={width:"100%",minHeight:44,border:"1px solid var(--border)",borderRadius:12,padding:10,background:"var(--surface-2)",color:"var(--text)"}
// Returning from a profile should keep the seller's place in a long route or portfolio.
export function useProfileNavigation(){
  const [id,select]=useState<number|null>(null)
  const position=useRef(0)
  const returning=useRef(false)
  useLayoutEffect(()=>{
    if(id==null&&returning.current){
      returning.current=false
      window.scrollTo(0,position.current)
    }
  },[id])
  function open(client:number){
    position.current=window.scrollY
    select(client)
    window.scrollTo(0,0)
  }
  function back(){returning.current=true;select(null)}
  function reset(){returning.current=false;select(null)}
  return {id,open,back,reset}
}

export function SalesProfile({id,onBack,ordered}:{id:number;onBack:()=>void;ordered?:boolean}){
  const {pack,login,choose,openOrder,publications,agenda}=useField()
  const [selected,pick]=useState<number|null>(null)
  const [tab,change]=useState("Resumen")
  const [gross,setGross]=useState(false)
  const {profile,cached,error,retry}=useSalesProfile(id)
  const [now,tick]=useState(Date.now)
  useEffect(()=>{
    const sync=()=>tick(Date.now())
    const timer=setInterval(sync,30000)
    document.addEventListener("visibilitychange",sync)
    return ()=>{clearInterval(timer);document.removeEventListener("visibilitychange",sync)}
  },[])
  const day=santiagoDay(new Date(now))
  const island=!!pack?.catalog.melinka.includes(id)||fold(profile?.client.city||"")==="melinka"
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
      <StockBadge stock={cached?null:p.available??null} box={p.units_per_box}>
        {p.units_per_box?p.units_per_box+" un./caja":null}
      </StockBadge>
      <small>{grossPrice!=null?(island?"Melinka":"Ruta Facturas")+" bruto "+money(grossPrice):"Precio por confirmar"}</small>
      </CopyProduct>
      {entry&&active&&<button onClick={()=>pick(entry.id)}>Cotizar</button>}
    </article>}):<p className="muted">No hay productos que cumplan este criterio en el historial consultado.</p>
  }
  const client=agenda?.items.find(c=>c.client_bsale_id===id)
  const contact=useContext(ContactContext)?.byId.get(id)
  const info=contact?.data
  const lat=info?info.lat:client?.latitude
  const lon=info?info.lon:client?.longitude
  const nav=lat!=null&&lon!=null?
    buildGoogleMapsNavigation({latitude:lat,longitude:lon,city:profile?.client.city||null,clientName:profile?.client.display_name||""}).google_maps_url:
    client?.address?buildAddressSearchUrl({address:client.address,city:client.city,clientName:client.display_name}):null
  const phone=info?(info.phone?"+56"+info.phone:""):(profile?.client.phone||client?.phone||"").replace(/[^+\d]/g,"")
  const wa=contactWhatsapp(contact,whatsapp(phone))
  const catalog=pack?.portfolio.items.some(c=>c.client_id===id)
  const active=actions.find(a=>a.policy)
  const back=<button onClick={onBack}>← Volver</button>
  if(!profile||profile.client.client_id!==id||profile.date!==day)return <div className="sales-profile">{back}
    {error||profile?.date&&profile.date!==day?<section className="card">
      <p role="alert">{error||"Cambió el día. Actualiza la ficha."}</p>
      <button onClick={retry}>Reintentar</button>
    </section>:<section role="status" className="card">Consultando historial…</section>}
  </div>
  const {stats,coverage}=profile
  const trend=netTrend(profile)
  const days=stats.days_without_purchase
  const partial=coverage.closed<coverage.expected
  const trendLabel=trend?trend.percent.toLocaleString("es-CL",{signDisplay:"exceptZero",maximumFractionDigits:1})+"%":
    coverage.comparison_complete&&coverage.recent_complete?"Sin base":"Parcial"
  const total=gross?stats.gross_30d:stats.net_30d
  return <div className="sales-profile">
    {selected!=null&&active&&<ProductQuote key={[id,active.id,active.revision,day].join(":")} profile={profile} ordered={ordered}
      day={day} action={active} productId={selected} dismiss={()=>pick(null)}/>}
    <header className="profile-header">
      <div className="sales-line">{back}
        <small className="muted">{cached?"Ficha descargada":"Ficha comercial"} · {island?"Melinka":"Ruta Facturas"}</small>
      </div>
      <h1>{profile.client.display_name}</h1>
      <p className="muted">{[client?.address,profile.client.city||client?.city].filter(Boolean).join(" · ")}</p>
      <div className="profile-actions">
        {phone.length>=7&&<a className="btn" href={"tel:"+phone}><SalesIcon id="calls"/>Llamar</a>}
        {wa&&<a className="btn" href={wa} target="_blank" rel="noreferrer">WhatsApp</a>}
        {nav&&<a className="btn" href={nav} target="_blank" rel="noreferrer">{lat==null?"Dirección":"Cómo llegar"}</a>}
        {catalog&&<button className="btn-primary" onClick={()=>openOrder(id)}><SalesIcon id="orders"/>Armar pedido</button>}
        {catalog&&<button onClick={()=>{choose(id);location.hash="catalog"}}>Catálogo</button>}
      </div>
      {info&&<details className="contact-detail"><summary>{info.verified?"Teléfono confirmado":info.phone?"Por verificar":"Sin teléfono"} · {info.person||"Contacto"} {info.schedule}</summary>
        <p>{phone||"Sin número"}{info.alternate&&" · Alternativo +56 "+info.alternate}</p>
        {info.note&&<p>{info.note}</p>}
        <ContactButton id={id}/>
      </details>}
    </header>
    <div className="profile-tabs" role="group" aria-label="Información del cliente">
      {["Resumen","Productos","Documentos","Gestiones"].map(k=>
        <button key={k} aria-pressed={tab===k} onClick={()=>change(k)}>{k}</button>)}
    </div>
    <div hidden={tab!=="Resumen"} className="guide-summary">
      {profile.client.observations&&<p className="field-notice">{profile.client.observations}</p>}
      <section className="card sales-offer">
        <div className="offer-heading"><h2>Qué ofrecer hoy</h2>
          {active&&<DiscountTools key={[id,active.id,active.revision,day,stats.last_purchase].join(":")} action={active} day={day} profile={profile} ordered={ordered}/>}
        </div>
        {ordered&&<p className="field-notice">Ya tiene una OC hoy. Revisa el pedido en Bsale antes de ofrecer más productos.</p>}
        {profile.history?.[0]?.note&&<small className="muted">Última gestión · {profile.history[0].note}</small>}
        {partial&&<small className="order-alert">Historial parcial · {coverage.closed}/{coverage.expected} días de BC</small>}
        {pack&&catalog&&login?<SalesGuide key={JSON.stringify([login.key,pack.catalog.seller,id,day])}
          profile={profile} source={pack.catalog} login={login} policy={active?.policy??null} now={now} quote={pick}/>:
          <p className="muted">Actualiza el catálogo y la cartera para ver las sugerencias.</p>}
      </section>
    </div>
    {tab==="Resumen"&&<>
      <details className="card guide-history">
        <summary>Última compra · {days==null?"Sin registro":days===1?"Ayer":"Hace "+days+" días"} · {money(stats.last_net)} neto</summary>
      <section className="card profile-pulse">
        <div className="profile-kpis">
          <div><small>Última compra</small><b>{days==null?"Sin registro":days===1?"Ayer":"Hace "+days+" días"}</b><small>{stats.last_purchase?fmt(stats.last_purchase):"En 180 días"}</small></div>
          <div><small>Último neto</small><b>{stats.last_net==null?"—":money(stats.last_net)}</b><small>Por documento</small></div>
          <div><small>Compras en 30 días</small><b>{!coverage.recent_complete&&!stats.purchases_30d?"—":stats.purchases_30d}</b><small>Facturas y boletas</small></div>
          <div><small>Variación neta</small><b className={!trend||!trend.percent?"":trend.percent>0?"sales-ok":"sales-amber"}>{trendLabel}</b><small>30 días vs. 30 previos</small></div>
        </div>
        <small className="profile-source">BC · Hasta ayer{partial?" · Historial parcial, "+coverage.closed+"/"+coverage.expected+" días":""}</small>
      </section>
      <section className="card profile-finance">
        <div className="sales-line"><strong>Últimos 30 días</strong>
          <div className="sales-actions">{[false,true].map(b=><button key={String(b)} aria-pressed={gross===b} onClick={()=>setGross(b)}>{b?"Bruto":"Neto"}</button>)}</div>
        </div>
        <h2>{total==null||!coverage.recent_complete&&Number(total)===0?"Por confirmar":money(total)}</h2>
        <small>Venta {gross?"bruta":"neta"} después de NC{!coverage.recent_complete?" · Monto parcial":""}</small>
        <details className="sales-detail">
          <summary>Ver detalle de compras</summary>
          <p>{stats.purchases_30d} {stats.purchases_30d===1?"documento":"documentos"} de venta · {stats.credits_30d} NC por {money(gross?stats.credit_gross_30d:stats.credit_net_30d)}</p>
          {trend&&<p>Neto de los 30 días anteriores · {money(trend.prior)}<br/>Variación neta · {money(trend.change)}</p>}
          <small className="muted">Bodega Central · Desde {fmt(profile.history_from)} · {coverage.closed}/{coverage.expected} días disponibles. Incluye compras con otros vendedores.</small>
        </details>
      </section>
      </details>
      {actions.length>0&&<section className="card"><h2>Estrategias vigentes</h2>
        {actions.map(a=><details key={a.id} className="sales-detail">
          <summary>{a.highlighted?"★ ":""}{a.title}<small>Hasta el {fmt(a.ends_on)}</small></summary>
          <p style={{whiteSpace:"pre-wrap"}}>{a.description}</p>
          {a.flyer&&<img src={a.flyer} alt={a.title}/>}
        </details>)}
      </section>}
    </>}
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
    </section>}
  </div>
}
export function SalesClientTools({recover=false,buyers}:{recover?:boolean;buyers?:Set<number>}){
  const {pack}=useField()
  const contacts=useContext(ContactContext)
  const [sort,order]=useState(recover?"value":"oldest")
  const [mode,setMode]=useState<"all"|"inactive"|"no_history"|"no_geo"|"no_phone">(recover?"inactive":"all")
  const [q,setQ]=useState("")
  const [search,setSearch]=useState("")
  const [offset,setOffset]=useState(0)
  const [data,setData]=useState<SalesPortfolio|null>(null)
  const [error,setError]=useState("")
  const profile=useProfileNavigation()
  const [revision,setRevision]=useState(0)
  useEffect(()=>{
    const ctrl=new AbortController();setData(null);setError("")
    if(pack&&(!(mode==="no_geo"||mode==="no_phone")||pack.portfolio.items.every(c=>typeof c[mode]==="boolean"))){
      try{
        const items=pack.portfolio.items.map(c=>{
          const info=contacts?.byId.get(c.client_id)?.data
          return info?{...c,phone:info.phone,no_phone:!info.phone,no_geo:info.lat==null}:c
        })
        setData(localPortfolio({...pack.portfolio,items},mode,search,offset,sort))
      }
      catch{setError("Faltan cierres para comparar. Elige otro orden.")}
      return
    }
    void getSalesPortfolio(mode,search,offset,ctrl.signal,sort).then(v=>{if(!ctrl.signal.aborted)setData(v)}).catch(e=>{if(!ctrl.signal.aborted)setError(e instanceof Error?e.message:"Cartera no disponible.")})
    return ()=>ctrl.abort()
  },[mode,search,offset,revision,sort,pack,contacts])
  if(profile.id!=null)return <SalesProfile id={profile.id} ordered={buyers?.has(profile.id)} onBack={profile.back}/>
  return <div style={{display:"grid",gap:12}}>
    {!recover&&<a className="btn" href="#contacts">Verificar clientes · Teléfono y ubicación</a>}
    <section className="card" style={{display:"grid",gap:10}}>
      <div style={{display:"flex",flexWrap:"wrap",gap:8}}>
      {([["inactive","30+ días"],["all","Todos"],["no_history","Sin historial"]] as const).map(([k,label])=><button key={k} aria-pressed={mode===k} className={mode===k?"btn btn-primary":"btn"} onClick={()=>{setMode(k);setOffset(0)}}>{label}</button>)}
      </div>
      {!recover&&<div className="sales-actions">{([["no_geo","Sin georreferencia"],["no_phone","Sin teléfono"]] as const).map(([k,label])=><button key={k} aria-pressed={mode===k} onClick={()=>{setMode(k);setOffset(0)}}>{label}</button>)}</div>}
      <select aria-label="Orden de cartera" value={sort} onChange={e=>{order(e.target.value);setOffset(0)}}>
        <option value="oldest">Más días sin compra</option><option value="value">Mayor neto histórico</option>
        <option value="city">Sector</option><option value="drop">Mayor caída · 30 días</option>
      </select>
      <form onSubmit={e=>{e.preventDefault();setSearch(q.trim());setOffset(0);setRevision(v=>v+1)}} style={{display:"flex",gap:8}}>
        <input style={{...field,flex:1}} value={q} maxLength={100} onChange={e=>setQ(e.target.value)} placeholder="RUT, nombre o comuna" aria-label="Buscar cliente"/><button className="btn" type="submit">Buscar</button>
      </form>
      <p className="muted">Bodega Central · Últimos 180 días. {data&&<>Conciliados {data.coverage.closed} de {data.coverage.expected} días cerrados. Hasta ayer.</>}</p>
      {error?<><p role="alert">{error}</p><button className="btn" onClick={()=>setRevision(v=>v+1)}>Reintentar</button></>:null}
      {!data&&!error?<p>Consultando clientes…</p>:null}
      {data?<>{data.coverage.closed<data.coverage.expected&&<div role="status" className="banner">Carga parcial. Confirma la última compra antes de contactar al cliente.</div>}{!data.items.length?<p className="muted">No hay clientes en este filtro.</p>:null}
      {data.items.map(c=><article key={c.client_id} style={{border:"1px solid var(--border)",borderRadius:12,padding:12,background:"var(--surface-2)"}}>
        <strong>{c.display_name}</strong>{c.rut&&<small className="muted">RUT {formatRutDisplay(c.rut)}</small>}
        <p className="muted">{c.city||"Sin comuna"} · {c.days_without_purchase==null?"Sin registro en 180 días":c.days_without_purchase+" días desde última registrada"}</p>
        {data.coverage.closed===data.coverage.expected&&c.days_without_purchase!=null&&<small className="sales-ok">{c.days_without_purchase>=90?"Recuperar":c.days_without_purchase>=60?"Inactivo":c.days_without_purchase>=30?"En riesgo":c.days_without_purchase>=15?"Seguimiento":"Activo"}</small>}
        {(c.no_geo||c.no_phone)&&<p className="muted">{[c.no_geo?"Sin georreferencia":"",c.no_phone?"Sin teléfono":""].filter(Boolean).join(" · ")}</p>}
        {c.last_purchase&&<div className="meta-row"><span>Última venta · {fmt(c.last_purchase)}</span><strong>{money(c.last_net)}</strong></div>}
        {c.net_history!=null&&<div className="meta-row"><span>Neto registrado · 180 días</span><strong>{money(c.net_history)}</strong></div>}
        {sort==="drop"&&c.decline!=null&&<p>Variación neta · {money(-c.decline)}</p>}
        <div className="meta-row"><span>Neto con NC · 30 días</span><strong>{!data.coverage.recent_complete&&Number(c.net_30d)===0?"Por confirmar":money(c.net_30d)}</strong></div>
        <button className="btn btn-primary btn-compact" onClick={()=>profile.open(c.client_id)}>Ver ficha</button> <ContactButton id={c.client_id}/>
      </article>)}
      <div style={{display:"flex",justifyContent:"space-between",gap:8}}>
        <button className="btn" disabled={!offset} onClick={()=>setOffset(n=>Math.max(0,n-100))}>Anterior</button>
        <button className="btn" disabled={!data.has_more} onClick={()=>setOffset(n=>n+100)}>Siguiente</button>
      </div></>:null}
    </section>
  </div>
}
