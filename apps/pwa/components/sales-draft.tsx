"use client"
import {useEffect,useMemo,useRef,useState} from "react"
import {cancelDiscount,getFieldCatalog,getSalesPublications,type FieldCatalog,type FieldProduct,type SalesPortfolioClient,type SellerOrders,type SalesPublications} from "@/lib/api"
import {available,bonusOpportunity,buyingRhythm,caseOffers,clientSearch,currentPrice,isMelinka,opportunities,orderCatalog,priceOrder,productIndex,productMatches,santiagoDay,stockStatus,suggestedMix,units,type DraftLine} from "@/lib/sales-field"
import {InvoiceApproval,useInvoiceApproval} from "./sales-approval"
import {StockBadge} from "./sales-stock"
import {formatRutDisplay} from "@/lib/format-rut"
import {SalesIcon} from "./sales-navigation"
import {simulate} from "@/lib/discounts"
import {listDrafts,localDraft,sameLogin,type Draft,type Login} from "@/lib/sales-storage"
import {clp,ProductPhoto,whatsapp} from "./sales-dashboard"
import {useField,Preparation} from "./sales-field-provider"
import {useSalesProfile} from "./use-sales-profile"
import {Negotiation} from "./sales-discounts"
import {CaseOffer} from "./sales-case-offer"
import {CopyProduct} from "./sales-barcode"

type Props={online:boolean;details?:SellerOrders["items"][number]["details"]}
type Order=ReturnType<typeof priceOrder>
const dateLabel=(date:string)=>date.split("-").reverse().join("/")
const title=(p:FieldProduct)=>[p.name,p.description].filter(Boolean).join(" · ")
const money=(n:number|null)=>n==null?"Por confirmar":clp(n)
const productCount=(n:number)=>n+(n===1?" producto":" productos")
const stages={draft:"Borrador",sent:"Enviado",accepted:"Aprobado · pasar a Bsale",registered:"OC vinculada",rejected:"Rechazado"}
const stageOf=(d:Draft)=>stages[d.stage??"draft"]

function strategy(news:SalesPublications|null,catalog:FieldCatalog){
  const day=catalog.date
  return news?.seller===catalog.seller&&news.date===day&&day===santiagoDay()?
    news.strategies.find(s=>s.policy&&s.starts_on<=day&&s.ends_on>=day):undefined
}
function fingerprint(order:Order,catalog:FieldCatalog,island:boolean,news:SalesPublications|null){
  const rule=strategy(news,catalog)
  return JSON.stringify([catalog.date,island,rule?.id,rule?.revision,order.rows.map(r=>
    [r.id,r.p?.name,r.p?.description,r.p?.bar_code,r.p?.units_per_box,catalog.items.find(p=>p.id===r.id)?.units_per_box,r.count,r.gross,r.net,r.rate,r.final,r.eligible])])
}
function quoteRate(r:Order["rows"][number]){
  if(r.gross==null)return "Precio por confirmar"
  const size=r.p?.units_per_box??0
  const price=r.gross*(100-r.rate)/100
  return [clp(Math.round(price))+" por un.",size>1&&r.count>=size&&clp(Math.round(price*size))+" por caja de "+size,
    r.rate>0&&r.rate+"% en "+r.eligible+" un.",
    r.rate>0&&r.eligible<r.count&&(r.count-r.eligible)+" un. sueltas a "+clp(r.gross)].filter(Boolean).join(" · ")
}
function EditLine({row,lines,catalog,island,now,policy,busy,replace,close}:{
  row:Order["rows"][number];lines:DraftLine[];catalog:FieldCatalog;island:boolean;now:number
  policy:Parameters<typeof priceOrder>[4];busy:boolean;replace:(lines:DraftLine[])=>Promise<boolean>;close:()=>void
}){
  const size=row.p?.units_per_box??0
  const box=Number.isSafeInteger(size)&&size>1?size:0
  const [cases,setCases]=useState(String(box?Math.floor(row.count/box):0))
  const [loose,setLoose]=useState(String(box?row.count%box:row.count))
  const [excluded,exclude]=useState(!!row.excluded)
  const [quick,showPrice]=useState(false)
  const count=Number(cases)*box+Number(loose)
  const valid=[cases,loose].every(n=>/^\d{0,6}$/.test(n))&&count>=1&&count<=999999
  const changed=lines.map(l=>l.id===row.id?{...l,count,excluded}:l)
  const projected=valid?priceOrder(changed,catalog,island,now,policy,simulate):null
  const line=projected?.rows.find(r=>r.id===row.id)
  const ready=!!(projected?.valid&&line?.gross)
  if(quick)return <section className="order-quick">
    <div className="sales-line"><b>LA QUILLOTANA</b><button onClick={()=>showPrice(false)}>Volver</button></div>
    <ProductPhoto url={row.p?.photo}/>
    <h2>{row.p&&title(row.p)}</h2>
    {ready&&line?.gross?<><small>{units(line.count,box)} en esta propuesta</small>
      <strong>{clp(Math.round(line.gross*(100-line.rate)/100))}</strong> por unidad{line.rate>0&&line.eligible<count?" con descuento":""}
      {box>0&&count>=box&&<p>{clp(Math.round(line.gross*box*(100-line.rate)/100))} por caja de {box}</p>}
      {!!line.rate&&<p className="sales-ok">{line.rate}% en {line.eligible} un. · Ahorras {clp(line.saving)}</p>}
      {line.rate>0&&count>line.eligible&&<small>{count-line.eligible} un. sueltas a {clp(line.gross)}</small>}
      <h2>Subtotal · {money(line.final)}</h2>
      <small>Simulación con impuestos. Sujeta a confirmación de precio y disponibilidad.</small>
    </>:<p>Actualiza la propuesta para revisar el precio.</p>}
  </section>
  return <form onSubmit={e=>{e.preventDefault();if(valid&&(row.stock==null||count<=row.stock))void replace(changed)}}>
    <h2>{row.p&&title(row.p)}</h2>
    <div className="order-quantities">
      {box>0&&<label>Cajas de {box}<input type="number" name="boxes" min="0" max="999999" step="1" inputMode="numeric" value={cases} onChange={e=>setCases(e.target.value)}/></label>}
      <label>Unidades sueltas<input type="number" name="units" min="0" max="999999" step="1" inputMode="numeric" value={loose} onChange={e=>setLoose(e.target.value)}/></label>
    </div>
    <StockBadge stock={row.stock} box={box} count={valid?count:0}/>
    <label className="order-check"><input type="checkbox" name="exclude" checked={excluded} onChange={e=>exclude(e.target.checked)}/>Excluir de los tramos y descuentos</label>
    <div className="order-estimate" aria-live="polite">
      {!valid?<small className="order-alert">Ingresa una cantidad entera de 1 a 999.999 unidades.</small>:
        ready&&line&&projected?<><b>{quoteRate(line)}</b>
          <div className="sales-line"><span>Subtotal · {count} un.</span><b>{money(line.final)}</b></div>
          <div className="sales-line"><span>Pedido con este cambio</span><b>{money(projected.gross)}</b></div>
        </>:<small className="order-alert">{line?.warning||"Revisa las otras líneas del pedido antes de cotizar."}</small>}
    </div>
    <button type="button" disabled={!ready||busy} onClick={()=>showPrice(true)}>Mostrar precio al cliente</button>
    <button type="submit" className="btn-primary" disabled={!valid||busy||row.stock!=null&&count>row.stock}>Actualizar cantidad</button>
    <button type="button" onClick={close}>Cancelar</button>
  </form>
}

function summary(order:Order,c:SalesPortfolioClient,d:Draft,date:string){
  return ["La Quillotana · Propuesta para "+c.display_name,
    d.store&&d.store!==c.display_name&&"Local · "+d.store,d.payment&&"Pago · "+d.payment,d.delivery&&"Entrega solicitada · "+dateLabel(d.delivery),
    ...order.rows.map(r=>[r.p&&title(r.p),units(r.count,r.p?.units_per_box),quoteRate(r),money(r.final)].join(" — ")),
    order.saving>0&&"Ahorro · "+clp(order.saving),"Total con impuestos · "+money(order.gross),
    "Precios unitarios redondeados. El total se calcula por línea.",
    "Válida el "+dateLabel(date)+", sujeta a confirmación de precio y disponibilidad. Sin reserva de stock.",
    "¿Te parece bien este pedido o cambiamos algo?"].filter(Boolean).join("\n")
}

export function Orders(props:Props){
  const {pack,login,client,choose}=useField()
  const [q,search]=useState("")
  const [saved,setSaved]=useState<Draft[]>([])
  const [failed,error]=useState(false)
  const seller=pack?.catalog.seller
  useEffect(()=>{
    let active=true
    setSaved([]);error(false)
    if(login&&seller&&!client)listDrafts(login,seller).then(rows=>{
      if(active&&sameLogin(login))setSaved(rows)
    }).catch(()=>{if(active)error(true)})
    return ()=>{active=false}
  },[seller,login,client])
  const customers=pack?.portfolio.items??[]
  const customer=customers.find(c=>c.client_id===client)
  const savedById=new Map(saved.map(d=>[d.client,d]))
  const match=clientSearch(q)
  const matches=customer?[]:customers.map(c=>({c,score:match(c)})).filter(m=>m.score)
    .sort((a,b)=>b.score-a.score||Number(savedById.has(b.c.client_id))-Number(savedById.has(a.c.client_id))||a.c.display_name.localeCompare(b.c.display_name,"es"))
  const oldCopy=customers.some(c=>c.rut===undefined)
  return <div className="order-workspace">
    <Preparation offline={!props.online}/>
    {login&&pack&&(customer?
      <Workbench {...props} key={JSON.stringify([login.key,seller,client])} customer={customer} catalog={pack.catalog} login={login}/>:
      <section className="card order-start">
        <h2>¿A quién vas a vender?</h2>
        <input type="search" aria-label="Buscar cliente para pedido" placeholder="RUT, nombre, comuna o código" autoComplete="off" spellCheck={false} value={q} onChange={e=>search(e.target.value)}/>
        <div className="sales-line">
          <small className="muted" role="status">{matches.length} {matches.length===1?"cliente":"clientes"}</small>
          <small className="muted">Borradores en este equipo</small>
        </div>
        {oldCopy&&<small className="order-alert">Para buscar por RUT, actualiza tu cartera con conexión.</small>}
        {failed&&<p role="alert">No pudimos listar los borradores guardados.</p>}
        {client!==0&&<button onClick={()=>choose(0)}>Actualizar selección</button>}
        <div className="order-clients">{matches.map(({c})=>{
          const d=savedById.get(c.client_id)
          return <button key={c.client_id} onClick={()=>{search("");choose(c.client_id)}}>
            <span className="order-client-name"><strong>{c.display_name}</strong><small>#{c.client_id}</small></span>
            <small className="muted">{[c.rut&&"RUT "+formatRutDisplay(c.rut),c.city].filter(Boolean).join(" · ")}</small>
            {d&&<small className="sales-ok">{stageOf(d)} · {productCount(d.lines.length)}</small>}
          </button>
        })}</div>
        {!matches.length&&<p>Sin coincidencias en tu cartera.</p>}
      </section>)}
    <details className="order-simulator"><summary>Simular descuentos por separado</summary>
      <Negotiation/>
    </details>
  </div>
}

type WorkProps=Props&{customer:SalesPortfolioClient;catalog:FieldCatalog;login:Login}
function Workbench(props:WorkProps){
  const {customer,catalog,login}=props
  const {choose}=useField()
  const [draft,set]=useState<Draft>()
  const [issue,error]=useState("")
  const [reload,retry]=useState(0)
  const [busy,wait]=useState(false)
  const lock=useRef(false)
  useEffect(()=>{
    let active=true
    error("");set(undefined)
    localDraft(login,catalog.seller,customer.client_id).then(d=>{
      if(active&&sameLogin(login))set(d)
    }).catch(()=>{if(active)error("No se pudo abrir el borrador en este equipo.")})
    return ()=>{active=false}
  },[reload,login,catalog.seller,customer.client_id])
  async function save(d:Draft){
    if(lock.current||issue)return false
    lock.current=true;wait(true)
    try{
      const next=await localDraft(login,catalog.seller,customer.client_id,d)
      if(!sameLogin(login))return false
      set(next)
      return true
    }catch{
      error("Cambio sin guardar. Revisa el espacio disponible o si usaste otra pestaña.")
      return false
    }finally{wait(false);lock.current=false}
  }
  if(issue)return <section role="alert" className="field-notice">{issue}
    <button onClick={()=>retry(reload+1)}>Recargar borrador</button><button onClick={()=>choose(0)}>Volver</button>
  </section>
  return draft?<Editor {...props} draft={draft} saving={busy} save={save}/>:<p>Abriendo borrador…</p>
}

type EditorProps=WorkProps&{draft:Draft;saving:boolean;save:(d:Draft)=>Promise<boolean>}
function Editor(props:EditorProps){
  const {customer,catalog:source,login,online,details,draft:d,save,saving}=props
  const {publications,choose,refresh,product}=useField()
  const {profile,error}=useSalesProfile(customer.client_id)
  const [now,tick]=useState(Date.now)
  const [q,search]=useState("")
  const [selected,select]=useState(product)
  const [browsing,browse]=useState(false)
  const [guidance,setGuidance]=useState(false)
  const approval=useRef<HTMLInputElement>(null)
  const [undo,setUndo]=useState<{rev:number;lines:DraftLine[]}>()
  const [notice,notify]=useState("")
  const [checking,check]=useState(false)
  const [editing,edit]=useState<number>()
  const [reviewed,review]=useState("")
  const [shown,show]=useState("")
  const quantity=useRef<HTMLDialogElement>(null)
  const preview=useRef<HTMLDialogElement>(null)
  const info=useRef<HTMLDialogElement>(null)
  useEffect(()=>{
    choose(customer.client_id)
    const update=()=>tick(Date.now())
    const timer=setInterval(update,30000)
    document.addEventListener("visibilitychange",update)
    return ()=>{clearInterval(timer);document.removeEventListener("visibilitychange",update)}
  },[customer.client_id])
  const day=santiagoDay(new Date(now))
  const action=strategy(publications,source)
  const policy=action?.policy??null
  const catalog=useMemo(()=>orderCatalog(source,policy),[source,policy])
  const island=isMelinka(catalog,customer.client_id,customer.city)
  const base=useMemo(()=>priceOrder(d.lines,catalog,island,now,policy,simulate),[d.lines,catalog,island,now,policy])
  const capped=base.rows.filter(line=>line.manager)
  const eligible=base.valid&&(!d.delivery||d.delivery>=day)&&policy?.seller_cap===8&&capped.length>0&&
    capped.every(line=>line.requested===9||line.requested===10)
  const requested=useMemo(()=>eligible?priceOrder(d.lines,catalog,island,now,policy,simulate,true):base,
    [eligible,base,d.lines,catalog,island,now,policy])
  const payload=eligible?JSON.stringify({
    client_id:customer.client_id,strategy_id:action?.id,revision:action?.revision,day,island,invoice:true,
    store:d.store??customer.display_name,payment:d.payment??"",delivery:d.delivery||null,
    lines:base.rows.map((r,i)=>({id:r.id,count:r.count,excluded:!!r.excluded,eligible:r.eligible,
      price:r.gross,net:r.net,rate:r.rate,requested:requested.rows[i].rate}))
  }):""
  const exception=useInvoiceApproval({ticket:d.discountTicket,payload,online,login,base:base.gross,requested:requested.gross})
  const busy=saving||checking||exception.sending
  const order=exception.granted?requested:base
  const inferred=order.rows.filter(r=>r.kind==="bonus"&&source.items.find(p=>p.id===r.id)?.units_per_box==null)
  const stamp=fingerprint(order,source,island,publications)
  const approved=reviewed===stamp
  const valid=order.valid&&(!d.delivery||d.delivery>=day)
  const changed=d.stage&&d.snapshot!==stamp
  const locked=!!d.stage
  const needsReview=!locked&&!!order.saving&&!approved
  const oc=day===catalog.date?details?.filter(r=>r.client===customer.client_id)??[]:[]
  const ready=valid&&!changed&&(!d.discountTicket||exception.granted||exception.current?.status==="rejected")
  const rows=order.rows
  const opportunitiesHere=useMemo(()=>opportunities(catalog,publications,profile,island,d.lines,d.skip??[],now),
    [catalog,publications,profile,island,d.lines,d.skip,now])
  const bonus=useMemo(()=>bonusOpportunity(catalog,order,policy,simulate,island,d.skip??[],now),
    [catalog,order,policy,island,d.skip,now])
  const tip=exception.granted?null:bonus??opportunitiesHere[0]
  const offers=useMemo(()=>valid&&!locked&&!exception.granted?
    caseOffers(catalog,order,policy,simulate,island,d.skip??[],now,opportunitiesHere,profile):null,
    [valid,locked,exception.granted,catalog,order,policy,island,d.skip,now,opportunitiesHere,profile])
  const canUndo=!locked&&undo?.rev===d.rev
  const showProducts=!!selected||!!q.trim()||browsing
  const picks=profile?suggestedMix(profile,catalog,null,now).filter(r=>!d.lines.some(l=>l.id===r.product.id)):[]
  const starter=picks.flatMap(({product:p,stock})=>{
    const h=profile?.habitual.find(r=>r.variant_id===p.id)
    if(!h||h.purchases<2||Number(h.units)<=0)return []
    const count=Math.min(Math.round(Number(h.units)/h.purchases),Math.floor(stock),999999)
    return Number.isSafeInteger(count)&&count>0?[{id:p.id,count}]:[]
  })
  const proposed=!rows.length&&starter.length&& !oc.length&& !locked?
    priceOrder(starter,catalog,island,now,policy,simulate):null
  const rhythm=profile&&buyingRhythm(profile)
  const days=profile?.stats.days_without_purchase
  const deliveryTerms=!d.payment&&!d.delivery?"Pago y fecha por acordar":
    [d.payment||"Pago por acordar",d.delivery?dateLabel(d.delivery):"Fecha por acordar"].join(" · ")
  const memo=summary(order,customer,d,catalog.date)+(exception.granted?"\nDescuento válido solo con factura.":"")
  const url=whatsapp(customer.phone)
  const index=useMemo(()=>productIndex(catalog.items),[catalog.items])
  const results=useMemo(()=>!showProducts?[]:selected?catalog.items.filter(p=>p.id===selected):q.trim()?
    productMatches(index,q,island,false,now).map(x=>x.item):
    catalog.items.filter(p=>(available(p,now)??0)>0&&currentPrice(p,island,false,now)),
    [showProducts,selected,catalog.items,index,q,island,now])
  const current=rows.find(r=>r.id===editing)
  const pitchAmount=tip&&tip.count>1?(tip.count===tip.p.units_per_box?"una caja":units(tip.count,tip.p.units_per_box)):"una unidad"
  const extra=tip&&!locked?priceOrder([...d.lines,{id:tip.p.id,count:tip.count}],catalog,island,now,policy,simulate):null
  async function changeProposal(next:Draft){
    if(d.discountTicket&&exception.current?.status!=="rejected"&&!confirm("Este cambio dejará sin efecto la solicitud y su autorización. ¿Continuar?"))return false
    if(!await save({...next,discountTicket:undefined}))return false
    if(d.discountTicket&&exception.current?.status!=="rejected"&&sameLogin(login)){
      void cancelDiscount(d.discountTicket).catch(()=>notify("Se desvinculó la solicitud. No se pudo avisar a gerencia. La autorización anterior no sirve para este cambio."))
    }
    return true
  }
  async function replace(lines:DraftLine[],reversible=false){
    if(busy||locked)return false
    notify("");review("");show("")
    if(!await changeProposal({...d,lines}))return false
    setUndo(reversible?{rev:d.rev+1,lines:d.lines}:undefined)
    quantity.current?.close()
    return true
  }
  async function addOffer(option:NonNullable<typeof offers>["options"][number]){
    if(busy||locked)return false
    // A tablet may have slept while the comparison was open.
    const time=Date.now()
    const fresh=priceOrder(option.lines,catalog,island,time,policy,simulate)
    if(!fresh.valid||fresh.gross!==option.gross||fresh.saving!==option.saving||
      strategy(publications,source)!==action||!sameLogin(login)){
      tick(time);notify("Revisa los precios, la estrategia y el stock antes de agregar estas cajas.")
      return false
    }
    return replace(option.lines,true)
  }
  function add(p:FieldProduct,count:number,reversible=false){
    const old=d.lines.find(l=>l.id===p.id)
    const next=(old?.count??0)+count
    if(next>999999||next>(available(p,Date.now())??0)){notify("Revisa el stock antes de agregar más unidades.");return}
    void replace(old?d.lines.map(l=>l.id===p.id?{...l,count:next}:l):[...d.lines,{id:p.id,count}],reversible)
  }
  async function verify(){
    if(!online||!navigator.onLine||!ready||busy)return false
    check(true);notify("")
    try{
      const signal=AbortSignal.timeout(15000)
      const [latest,news]=await Promise.all([getFieldCatalog(signal),getSalesPublications(signal)])
      const latestPolicy=strategy(news,latest)?.policy??null
      const fresh=priceOrder(d.lines,orderCatalog(latest,latestPolicy),island,Date.now(),latestPolicy,simulate,exception.granted)
      if(!sameLogin(login)||latest.price_source!=="raw-v2"||latest.items.some(p=>!p.mode)||latest.seller!==catalog.seller||
        news.seller!==catalog.seller||news.date!==day||!fresh.valid||latest.date!==santiagoDay()||
        latest.melinka.includes(customer.client_id)!==catalog.melinka.includes(customer.client_id)||
        fingerprint(fresh,latest,island,news)!==stamp||!await exception.verify()||!sameLogin(login)){
        notify("Cambió la propuesta o el stock. Actualiza y vuelve a revisar antes de seguir.")
        refresh();return false
      }
      return true
    }catch{
      notify("No se pudo verificar precio y stock. El borrador sigue guardado.")
      return false
    }finally{check(false)}
  }
  async function present(){
    if((online||d.discountTicket)&&!await verify())return
    show(stamp);notify("")
    preview.current?.showModal()
  }
  async function advance(stage:"sent"|"accepted"){
    if(!await verify())return
    await save({...d,stage,date:day,snapshot:stamp,proposal:memo})
  }
  function displayProduct(p:FieldProduct,reason?:string){
    const stock=available(p,now)
    const value=currentPrice(p,island,false,now)
    const size=p.units_per_box??0
    const hasCase=size>1&&Number.isSafeInteger(size)
    const count=d.lines.find(l=>l.id===p.id)?.count??0
    const {remaining}=stockStatus(stock,size,count)
    return <article key={p.id} className="order-item">
      <ProductPhoto url={p.photo}/>
      {reason&&<small className="order-reason">{reason}</small>}
      <strong>{title(p)}</strong>
      <StockBadge stock={stock} box={size} count={count}>
        {count>0&&<span>{units(count,size)} en pedido</span>}
        {(p.bar_code||p.code)&&<span className="stock-code">{p.bar_code||p.code}</span>}
      </StockBadge>
      {value==null?<b>Precio por confirmar</b>:<><b>{clp(value)}</b> por un.{hasCase&&" · "+clp(value*size)+" por caja"}</>}
      {(remaining>0||count>0)&&value!=null&&<div className="sales-actions">
        <button disabled={busy||remaining<1} onClick={()=>add(p,1)}>+ 1 un.</button>
        {hasCase&&<button disabled={busy||remaining<size} onClick={()=>add(p,size)}>+ Caja × {size}</button>}
      </div>}
    </article>
  }
  function goToReview(){
    setGuidance(false)
    requestAnimationFrame(()=>{
      approval.current?.focus({preventScroll:true})
      approval.current?.scrollIntoView({block:"center"})
    })
  }
  return <>
    <section className="card order-head">
      <div className="sales-line">
        <div><small className="order-reason">{stageOf(d)} · {island?"Melinka":"Ruta Facturas"} · BC</small>
          <h2>{customer.display_name}</h2>
          <small className="muted">{[customer.rut&&"RUT "+formatRutDisplay(customer.rut),customer.city].filter(Boolean).join(" · ")}</small>
          {days!=null&&<small className="muted">Última compra hace {days} días{rhythm?" · Cada "+rhythm+" días en promedio":""}</small>}
        </div>
        <button aria-label="Cambiar cliente" disabled={busy} onClick={()=>choose(0)}>Cambiar</button>
      </div>
      {!details&&<small className="muted">Revisa si ya hay una OC hoy antes de registrar.</small>}
      {oc.length>0&&<p className="order-alert">Ya tiene {oc.length} OC hoy. Revisa antes de repetir productos.</p>}
      <div className="sales-actions">
        {!locked&&<button aria-label="Datos de entrega" disabled={busy} onClick={()=>info.current?.showModal()}>Entrega</button>}
        <small className="muted">{d.store&&d.store!==customer.display_name&&d.store+" · "}{deliveryTerms}</small>
      </div>
    </section>
    <div className="order-session">
      {!locked&&<div className="order-switch" role="group" aria-label="Vista del pedido">
        <button aria-pressed={!guidance} onClick={()=>setGuidance(false)}><SalesIcon id="orders"/>Pedido ({rows.length})</button>
        <button aria-pressed={guidance} onClick={()=>setGuidance(true)}><SalesIcon id="focus"/>Para ofrecer</button>
      </div>}
    <div className={"order-layout"+(locked?" is-locked":guidance?" show-guidance":"")}>
      <div className="order-main">
        {!locked&&<aside className="card order-find">
          <div className="sales-line"><h2>Productos</h2>
            <button aria-label={showProducts?"Ocultar productos":"Ver catálogo"} aria-expanded={showProducts} onClick={()=>{select(undefined);search("");browse(!showProducts)}}>
              {showProducts?"Cerrar":"Catálogo"}
            </button>
          </div>
          <input type="search" placeholder="Producto o código" aria-label="Buscar producto para pedido"
            value={q} onChange={e=>{select(undefined);search(e.target.value);browse(false)}}/>
          {selected!=null&&<button onClick={()=>{select(undefined);browse(true)}}>Ver todos</button>}
          {showProducts&&<div className="order-results">
            {!selected&&!q&&!!picks.length&&<>
              <h3>{days!=null&&days>=30&&profile?.coverage.recent_complete?"Para recuperar al cliente":"Reposición sugerida"}</h3>
              {picks.map(r=>displayProduct(r.product,r.reason))}
            </>}
            {error&&!q&&<small className="muted">{error}</small>}
            {!selected&&!q&&<h3>Catálogo</h3>}
            {!results.length&&<p>Sin coincidencias. Prueba con otra descripción.</p>}
            {results.filter(p=>!!selected||!!q||!picks.some(r=>r.product.id===p.id)).slice(0,32).map(p=>displayProduct(p))}
            {results.length>32&&<small className="muted">Acota la búsqueda para ver más formatos.</small>}
          </div>}
        </aside>}
        {offers&&<button className="order-next" onClick={()=>setGuidance(true)}>
          <span>{offers.gap} {offers.gap===1?"caja":"cajas"} más {offers.options[0].add.length===1?"de cerveza":"para subir"}</span>
          <b>{offers.rate}% → {offers.options[0].rate}% <span aria-hidden="true">›</span></b>
        </button>}
        <section className="card order-review">
          <div className="sales-line"><h2>{changed?"Valores actuales":"Tu propuesta"}</h2><small className="muted">{saving?"Guardando…":productCount(rows.length)+" · "+rows.reduce((s,r)=>s+r.count,0)+" un."}</small></div>
          {proposed?.valid?<div className="order-starter">
            <strong>Pedido sugerido · {money(proposed.gross)}</strong>
            <small className="muted">Promedio por compra, limitado al stock de BC. Verifica con el cliente qué necesita reponer.</small>
            {proposed.rows.map(r=><div key={r.id} className="sales-line"><span>{title(r.p!)}</span><b>{units(r.count,r.p?.units_per_box)}</b></div>)}
            <button className="btn-primary" disabled={busy} onClick={()=>replace(starter,true)}>Usar esta reposición</button>
          </div>:!rows.length&&<p className="muted">Busca un producto o agrega una reposición. Las sugerencias se suman solo cuando tú las eliges.</p>}
          {locked&&d.proposal&&<details open={!!changed}>
            <summary>Propuesta enviada</summary><p style={{whiteSpace:"pre-line"}}>{d.proposal}</p>
          </details>}
          {changed&&<p role="alert" className="order-alert">La versión guardada cambió o venció. Los valores actuales requieren una nueva revisión y aprobación.</p>}
          {rows.map(r=>{
            const size=r.p?.units_per_box??0
            const hasCase=Number.isSafeInteger(size)&&size>1
            const cut=(mult:number)=>r.gross?clp(Math.round(r.gross*mult*(100-r.rate)/100)):"—"
            return <article key={r.id} className="order-row">
              <div className="order-product">
                <ProductPhoto url={r.p?.photo}/>
                <div><strong>{r.p?title(r.p):"Variante "+r.id}</strong>
                  <small className="muted">{units(r.count,size)} · {cut(1)} c/u{hasCase&&r.count>=size&&" · "+cut(size)+" por caja"}</small>
                  {!!r.rate&&<small className="sales-ok">{r.rate}% en {r.eligible} un. · Lista {money(r.gross)} c/u</small>}
                </div>
                <div><b>{money(r.final)}</b>{!!r.saving&&<small className="sales-ok">−{clp(r.saving)}</small>}</div>
              </div>
              {r.eligible>0&&r.rate>0&&r.count>r.eligible&&<small>{r.count-r.eligible} un. sueltas a precio de lista</small>}
              {r.p?.mode&&<small className="muted">{r.p.restriction==="total"?"0% · No suma volumen":r.p.restriction==="volume"?"0% · Solo suma volumen":r.p.mode==="pending"?"Sin clasificación · Precio de lista":r.p.conflict?"SEC en revisión · Precio de lista":r.deal?"Acción especial · Solo cajas completas":r.kind==="bonus"?"Comodín":""}</small>}
              {inferred.includes(r)&&<small className="order-alert">Comodín · Caja según SEC y estrategia. Confirma el envase y las unidades.</small>}
              {!locked&&r.p&&<StockBadge stock={r.stock} box={size} count={r.count}/>}
              {r.warning&&(locked||!r.gross)&&<small className="order-alert">{r.warning}</small>}
              {!locked&&<div className="sales-actions">
                <button disabled={busy||r.count<=1} aria-label={"Restar unidad "+r.id} onClick={()=>replace(d.lines.map(l=>l.id===r.id?{...l,count:l.count-1}:l))}>−</button>
                <button disabled={busy||!r.p} aria-label={"Editar cantidad "+r.id} onClick={()=>{edit(r.id);quantity.current?.showModal()}}>{r.count} un. ✎</button>
                <button disabled={busy||!r.p||r.count>=(r.stock??0)} aria-label={"Sumar unidad "+r.id} onClick={()=>r.p&&add(r.p,1)}>+</button>
                {hasCase&&<button disabled={busy||r.count+size>(r.stock??0)} onClick={()=>r.p&&add(r.p,size)}>+ Caja</button>}
                <button disabled={busy} onClick={()=>replace(d.lines.filter(l=>l.id!==r.id))}>Quitar</button>
              </div>}
              {!locked&&r.excluded&&<small className="muted">Excluido del descuento</small>}
              {d.stage==="accepted"&&ready&&<div className="sales-actions">
                <CopyProduct code={r.p?.bar_code}><b>{r.p?.bar_code||r.p?.code}</b> · {r.count} un. · {r.rate}% en {r.eligible} un.</CopyProduct>
                <button disabled={busy} aria-pressed={!!d.checked?.includes(r.id)}
                  onClick={()=>save({...d,checked:d.checked?.includes(r.id)?d.checked.filter(n=>n!==r.id):[...(d.checked??[]),r.id]})}>
                  {d.checked?.includes(r.id)?"✓ Ingresado":"Marcar ingresado"}</button>
              </div>}
            </article>
          })}
          <InvoiceApproval approval={exception} lines={[
            ...(base.result?.lines.filter(l=>capped.some(r=>!r.deal&&r.kind===l.kind))??[]),
            ...capped.filter(r=>r.deal).map(r=>({label:r.p?title(r.p):String(r.id),rate:r.requested,authorized:r.rate}))
          ]} ticket={d.discountTicket} locked={locked} busy={busy}
            online={online} enabled={eligible} saving={requested.saving-base.saving}
            ask={()=>void exception.request(id=>{review("");show("");return save({...d,discountTicket:id})})}
            discard={()=>void changeProposal(d)}/>
          {!locked&&!!rows.length&&<>
            {!policy&&<small className="muted">Precios de lista. Sin estrategia calculable vigente.</small>}
            {policy&&<details><summary>Ver cálculo de descuentos</summary>
              <small className="muted">Revisa ofertas, remates y excepciones al editar cada línea. Harinas y comodín quedan a precio de lista.</small>
              {order.rows.map(l=><div className="sales-line" key={l.id}><span>{l.p?title(l.p):l.id} · {l.eligible} un.</span><b>{l.rate}%</b></div>)}
              {order.counts.bonus>0&&<p>Comodín · {order.counts.bonus} cajas</p>}
              {!order.rows.some(l=>l.rate>0)&&<small>Sin tramos aplicables.</small>}
            </details>}
            {!!order.saving&&<label className="order-check"><input type="checkbox" ref={approval} checked={approved} onChange={e=>review(e.target.checked?stamp:"")}/>Revisé los descuentos y excluí las ofertas y remates.{inferred.length>0?" Confirmé el formato del comodín y sus unidades por caja.":""}</label>}
          </>}
          {order.overflow&&<small className="order-alert">Cantidad fuera del rango de la estrategia.</small>}
          {d.delivery&&d.delivery<day&&<p className="order-alert">Actualiza la fecha de entrega.</p>}
          {d.stage==="rejected"&&<p>Motivo · {d.reason}</p>}
          {d.stage==="registered"&&<p>OC {d.folio} · {d.date&&dateLabel(d.date)}</p>}
          {d.stage==="accepted"&&ready&&<>
            <p>Ingresa los productos manualmente en Bsale. Revisa cantidades, descuentos y total antes de vincular el folio.</p>
            {!!oc.length?oc.map(o=>{
              const missing=o.net==null||order.net==null
              const mismatch=!missing&&Math.round(Number(o.net))!==order.net
              const warning=missing?"Neto por confirmar. ":mismatch?"El neto de la OC difiere del estimado. ":""
              return <div key={o.number} className="sales-actions">
                <button disabled={busy||!online||!rows.every(r=>d.checked?.includes(r.id))}
                  onClick={()=>{if(confirm(warning+"¿Verificaste productos, cantidades y total de la OC "+o.number+" de este cliente en Bsale?"))void save({...d,date:day,stage:"registered",folio:o.number})}}>
                  Vincular OC {o.number} · Neto {money(o.net)}</button>
                {warning&&<small className="order-alert">{warning}</small>}
              </div>
            }):<small>Esperando una OC sincronizada hoy para este cliente.</small>}
          </>}
          {locked&&<div className="sales-actions">
            {d.stage==="sent"&&<button disabled={busy||!online||!ready} className="btn-primary" onClick={()=>{if(confirm("¿El cliente aprobó esta propuesta?"))void advance("accepted")}}>Cliente aprobó</button>}
            {d.stage==="sent"&&<button disabled={busy} onClick={()=>{
              const why=prompt("¿Por qué se rechazó la propuesta?")
              if(why?.trim())void save({...d,stage:"rejected",reason:why.trim().slice(0,250)})
            }}>Registrar rechazo</button>}
            {d.stage!=="registered"&&<button disabled={busy} onClick={()=>{if(confirm("¿Volver a borrador? Tendrás que confirmar la propuesta nuevamente.")){
              show("");review("");void changeProposal({...d,stage:undefined,reason:undefined,snapshot:undefined,proposal:undefined,checked:[]})
            }}}>Reabrir borrador</button>}
            {(d.stage==="registered"||d.stage==="rejected")&&<button disabled={busy} onClick={()=>{if(confirm("¿Reemplazar esta propuesta local por una nueva?")){show("");review("");void save({rev:d.rev,lines:[]})}}}>Nueva propuesta</button>}
          </div>}
        </section>
      </div>
      {!locked&&<aside className="order-guidance" aria-label="Sugerencias para negociar">
        {offers&&<CaseOffer offer={offers} busy={busy} online={online} apply={addOffer}/>}
        {tip&&<article className="order-tip">
          <div className="sales-line"><b>Para ofrecer ahora</b>
            <button disabled={busy} onClick={()=>save({...d,skip:[...(d.skip??[]),tip.p.id]})}>{opportunitiesHere.some(o=>o.p.id!==tip.p.id)?"Otra opción":"Omitir"}</button></div>
          <div className="order-feature">
            <ProductPhoto url={tip.p.photo}/>
            <div><strong>{title(tip.p)}</strong>
              {extra?.valid&&<b>{money(extra.rows[extra.rows.length-1].final)} por {units(tip.count,tip.p.units_per_box)}</b>}
            </div>
          </div>
          <small className="order-reason">{tip.reason}</small>
          {tip.note&&<p>{tip.note}</p>}
          <StockBadge stock={tip.stock} box={tip.p.units_per_box}>Lista {clp(tip.value)} c/u</StockBadge>
          {extra?.valid&&extra.gross!=null&&order.gross!=null&&
            <p>“¿Probamos con {pitchAmount} de {tip.p.name}? {extra.saving>order.saving&&<>Ahorras <b>{clp(extra.saving-order.saving)}</b> más y el </>}{extra.saving<=order.saving&&"El "}pedido quedaría en <b>{clp(extra.gross)}</b>.”</p>}
          <div className="sales-actions">
            <button className="btn-primary" disabled={busy} onClick={()=>add(tip.p,tip.count,true)}>+ {units(tip.count,tip.p.units_per_box)}</button>
            {extra?.valid&&extra.gross!=null&&order.gross!=null&&<>
              <span>{extra.gross>=order.gross?"+":""}{clp(extra.gross-order.gross)} al total</span>
              {extra.saving>order.saving&&<b className="sales-ok">Ahorro total de {clp(extra.saving)}</b>}
            </>}
          </div>
        </article>}
        {!tip&&!!d.skip?.length&&<button onClick={()=>save({...d,skip:[]})}>Volver a ver sugerencias</button>}
        {!offers&&!tip&&!d.skip?.length&&<div className="card order-idle">
          <b>Para ofrecer ahora</b>
          <p className="muted">{exception.granted?"La autorización es válida para los productos y cantidades de este pedido.":!valid&&rows.length?"Revisa el pedido para ver sugerencias.":"Sin sugerencias disponibles para este pedido."}</p>
        </div>}
      </aside>}
    </div>
      {notice&&<p role="status" className="order-alert">{notice}</p>}
      {!!rows.length&&<div className="order-bottom">
        {canUndo&&<div className="sales-line order-undo"><span role="status">Propuesta actualizada</span>
          <button disabled={busy} onClick={()=>replace(undo.lines)}>Deshacer</button></div>}
        <div className="order-totals" aria-live="polite">
          <div><small>Neto estimado</small><b>{money(order.net)}</b></div>
          {!!order.saving&&<div className="sales-ok"><small>Ahorro</small><b>{clp(order.saving)}</b></div>}
          <div><small>Total con impuestos</small><strong>{money(order.gross)}</strong></div>
        </div>
        <small>{online?"Stock de referencia · Sin reserva ni envío a Bsale":"Copia sin conexión · Confirma al recuperar señal"}</small>
        {(!d.stage||d.stage==="sent")&&<div className="sales-actions">
          {needsReview?<button disabled={busy} onClick={goToReview} className="btn-primary">Revisar descuentos</button>:
            <button disabled={busy||!ready} onClick={present} className="btn-primary">{checking?"Verificando…":"Vista cliente"}</button>}
          {!locked&&<button className="order-sent" disabled={busy||!ready||!online||shown!==stamp||needsReview} onClick={()=>{
            if(confirm("¿Ya compartiste esta propuesta con el cliente?"))void advance("sent")
          }}>Marcar enviada</button>}
        </div>}
      </div>}
    </div>
    <dialog className="sales-draft" ref={quantity} aria-label="Cantidad y descuento" onClose={()=>edit(undefined)}>
      {current&&<EditLine key={current.id+":"+current.p?.units_per_box} row={current} lines={d.lines} catalog={catalog}
        island={island} now={now} policy={policy} busy={busy} replace={replace} close={()=>quantity.current?.close()}/>}
    </dialog>
    <dialog className="sales-draft" ref={info} aria-label="Datos de entrega">
      <form key={d.rev} onSubmit={async e=>{
        e.preventDefault()
        const data=new FormData(e.currentTarget)
        const value=(key:string)=>String(data.get(key)||"").trim()
        if(await changeProposal({...d,store:value("store"),delivery:value("delivery"),payment:value("payment")})){
          show("");info.current?.close()
        }
      }}>
        <h2>Datos de entrega</h2>
        <label>Nombre del local<input name="store" maxLength={100} defaultValue={d.store??customer.display_name}/></label>
        <label>Forma de pago<select name="payment" defaultValue={d.payment||""}>
          <option value="">Por acordar</option><option>Transferencia</option><option>Efectivo</option><option>Mixto</option><option>Crédito sujeto a aprobación</option>
        </select></label>
        <label>Entrega solicitada<input type="date" name="delivery" min={day} defaultValue={d.delivery}/></label>
        <button className="btn-primary" disabled={busy}>Guardar datos</button>
        <button type="button" onClick={()=>info.current?.close()}>Cancelar</button>
      </form>
    </dialog>
    <dialog className="customer-quote order-customer" aria-label="Propuesta para el cliente" ref={preview}>
      <section>
        <div className="sales-line"><b>LA QUILLOTANA</b><button onClick={()=>preview.current?.close()}>Cerrar</button></div>
        <h2>{customer.display_name}</h2>
        {shown!==stamp||!ready?<p>Propuesta por actualizar</p>:<>
          <p>{[d.store!==customer.display_name&&d.store,d.payment,d.delivery&&"Entrega solicitada el "+dateLabel(d.delivery)].filter(Boolean).join(" · ")}</p>
          {rows.map(r=><article className="order-item" key={r.id}>
            <ProductPhoto url={r.p?.photo}/><strong>{r.p&&title(r.p)}</strong>
            <small>{units(r.count,r.p?.units_per_box)}{r.p?.units_per_box&&r.p.units_per_box>1&&r.count>=r.p.units_per_box?" · "+r.count+" un.":""}</small>
            <div className="sales-line"><span>{quoteRate(r)}</span><b>{money(r.final)}</b></div>
          </article>)}
          {!!order.saving&&<p className="sales-ok">Ahorras {clp(order.saving)}</p>}
          <h2>Total con impuestos · {money(order.gross)}</h2>
          {exception.granted&&<p>Descuento válido solo con factura.</p>}
          <p>Válida el {dateLabel(catalog.date)}. Sujeta a confirmación de precio y disponibilidad. Sin reserva de stock.</p>
          <small>Valores unitarios redondeados. El total se calcula por línea.</small>
          <div className="sales-actions">
            {online&&url&&<a className="btn btn-primary" href={url+"?text="+encodeURIComponent(memo)} target="_blank" rel="noreferrer">WhatsApp</a>}
            <button onClick={async()=>{
              try{await navigator.clipboard.writeText(memo);notify("Propuesta copiada")}
              catch{notify("No pudimos copiar. Usa Imprimir para guardar el PDF.")}
            }}>Copiar propuesta</button>
            <button onClick={()=>window.print()}>Imprimir / PDF</button>
          </div>
          <small role="status">{notice}</small>
        </>}
      </section>
    </dialog>
  </>
}
