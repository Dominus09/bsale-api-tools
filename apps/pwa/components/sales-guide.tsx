"use client"
import {useEffect,useMemo,useRef,useState} from "react"
import type {FieldCatalog,SalesClientProfile,SalesOpportunity} from "@/lib/api"
import {simulate,type DiscountPolicy} from "@/lib/discounts"
import {type GuideMode,guidePool,guideQuery,guidedSelection,spokenLine,typicalSpend} from "@/lib/sales-guide"
import {available,fold,isMelinka,orderCatalog,priceOrder,santiagoDay,units,type DraftLine} from "@/lib/sales-field"
import {localDraft,sameLogin,type Draft,type Login} from "@/lib/sales-storage"
import {useField} from "./sales-field-provider"
import {clp} from "./sales-dashboard"
import {StockBadge} from "./sales-stock"
import {CopyProduct} from "./sales-barcode"
import {GuideIntro} from "./sales-opportunity"

type Props={
  profile:SalesClientProfile
  source:FieldCatalog
  login:Login
  policy:DiscountPolicy|null
  now:number
  quote:(id:number)=>void
  opportunity?:SalesOpportunity
  ordered:boolean
}
type Order=ReturnType<typeof priceOrder>
type Selection=ReturnType<typeof guidedSelection>
const amount=(value:number|null)=>value==null?"Por confirmar":clp(value)

function Pitch({ideas,base,opening,all}:{ideas:Selection;base:Order;opening:Order;all:Order}) {
  const first=ideas[0]
  const firstRow=opening.rows[base.rows.length]
  const last=Number(first.previous?.last_paid)
  const price=Math.round(firstRow.final!/firstRow.count)
  const start=ideas.slice(0,opening.rows.length-base.rows.length)
  const extra=ideas.slice(start.length)
  const initial=opening.gross!-(base.gross??0)
  const previous=Math.round(last)>price
  const name=first.product.name.toLocaleLowerCase("es-CL")
  const prompt=first.label==="Recuperar"?"¿Cómo te fue con "+name+"? ":first.label==="Reponer"?"¿Te queda "+name+"? ":""
  const speech=(item:Selection[number])=>spokenLine(item,
    ideas.some(i=>i!==item&&i.product.name===item.product.name))
  const stage=extra.length?opening:base
  const improved=all.rows.find(row=>row.rate>(stage.rows.find(old=>old.kind===row.kind)?.rate??0))
  const change=all.gross!-(stage.gross??0)
  const discount=improved&&<span> Podríamos pedir un {improved.rate}% de descuento
    {all.rows.some(row=>row.rate!==improved.rate)?" en productos que participan":""}.</span>
  return <div className="guide-pitch">
    <strong>Cómo ofrecerlo</strong>
    <p>“{prompt}{previous&&<>{prompt?"Antes pagabas":"Por "+name+" pagabas"} {clp(Math.round(last))} c/u. Hoy podría quedar a {clp(price)}. </>}
      ¿Te dejo {start.map(speech).join(" y ")}?
      {!extra.length&&discount} {base.rows.length?(initial>=0?"El pedido subiría":"El pedido bajaría"):"Serían"} {clp(Math.abs(initial))}{opening.saving?" aprox.":""}”</p>
    {first.label==="Recuperar"&&<small>Si dejó de pedirlo, pregunta si fue por precio, por poca salida o porque aún le queda.</small>}
    {!!extra.length&&<>
      <strong>Para sumar algo más</strong>
      <p>“¿Te sumo {extra.map(speech).join(" y ")}?{discount} El pedido {change>=0?"subiría":"bajaría"} {clp(Math.abs(change))}.”</p>
    </>}
  </div>
}

function codes(code?:string|null){
  const value=code?.trim()
  return value&&/^\d{6,}$/.test(value)?value.slice(-6):value
}

function FirstIdea({idea,order,add,disabled}:{idea:Selection[number];order:Order;add:()=>void;disabled:boolean}){
  const {product,reason,stock,count,previous,label}=idea
  const row=order.rows[order.rows.length-1]
  const price=Math.round(row.final!/count)
  const last=Math.round(Number(previous?.last_paid))
  const prompt=label==="Recuperar"?"¿Todavía te queda o cambiaste de formato? ":
    label==="Bajó la compra"?"¿Cómo va la salida? ":label==="Reponer"?"¿Te queda para esta semana? ":""
  return <div className="guide-pitch">
    <div className="sales-line"><strong>{label}</strong><StockBadge stock={stock} box={product.units_per_box}/></div>
    <b>{product.name} · {product.description}</b>
    <small>{reason}</small>
    <p>“{prompt}¿Te dejo {spokenLine(idea,true)}?”</p>
    <small>{last>0&&last!==price&&<>Última vez {clp(last)} · </>}Hoy aprox. <b>{clp(price)} c/u</b></small>
    {!!row.rate&&<small>{row.rate}% sugerido en unidades que participan · Sujeto a revisión</small>}
    <button type="button" className="btn-primary" disabled={disabled} onClick={add}>Sumar al borrador · {amount(row.final)}</button>
  </div>
}

export function SalesGuide({profile,source,login,policy,now,quote,opportunity,ordered}:Props) {
  const {openOrder,refresh}=useField()
  const id=profile.client.client_id
  const seller=source.seller
  const [draft,setDraft]=useState<Draft>()
  const [issue,setIssue]=useState("")
  const [reload,load]=useState(0)
  const [busy,wait]=useState(false)
  const lock=useRef(false)
  const [query,setQuery]=useState("")
  const [expanded,expand]=useState(false)
  const [passed,pass]=useState<number[]>([])
  const [skip,omit]=useState<number[]>([])
  const [mode,setMode]=useState<GuideMode>("plan")
  const [group,setGroup]=useState("")
  const [startWith,start]=useState<number>()
  const historyList=useRef<HTMLDetailsElement>(null)
  const [quantities,setQuantities]=useState<Record<number,number>>({})
  const [smaller,reduce]=useState(false)
  const [notice,notify]=useState("")
  const [undo,remember]=useState<{draft:Draft;query:string;passed:number[];quantities:Record<number,number>;group:string;mode:GuideMode;startWith?:number}>()
  useEffect(()=>{
    let active=true
    setIssue("")
    setDraft(undefined)
    remember(undefined)
    localDraft(login,seller,id).then(copy=>{
      if(active&&sameLogin(login))setDraft(copy)
    }).catch(()=>{if(active)setIssue("No se pudo abrir el borrador guardado.")})
    return ()=>{active=false}
  },[login,seller,id,reload])

  const island=isMelinka(source,id,profile.client.city)
  const catalog=useMemo(()=>orderCatalog(source,policy),[source,policy])
  const {pool,ideas}=useMemo(()=>{
    const context={profile,catalog,policy,now,query:expanded?query:"",category:expanded?group:"",
      mode:expanded?mode:undefined,startWith:expanded?startWith:undefined,smaller:expanded&&smaller,quantities:expanded?quantities:{},
      opportunity:ordered?undefined:opportunity,limit:expanded?3:ordered?0:1,
      skip:[...skip,...(draft?.skip??[])],lines:draft?.lines??[]}
    const pool=guidePool(context)
    const remaining=expanded?{...pool,candidates:pool.candidates.filter(item=>!passed.includes(item.product.id))}:pool
    return {pool,ideas:draft?guidedSelection(context,remaining):[]}
  },[draft,profile,catalog,policy,now,query,group,mode,startWith,smaller,quantities,skip,passed,expanded,ordered,opportunity])
  const spend=typicalSpend(profile)
  const staleStock=!ideas.length&&source.items.length>0&&source.items.every(p=>available(p,now)==null)
  const category=guideQuery(query)
  const open=()=>openOrder(id)
  if(issue)return <><GuideIntro item={opportunity}/><div role="alert" className="field-notice">{issue} <button onClick={()=>load(reload+1)}>Recargar borrador</button></div></>
  if(!draft)return <p role="status">Abriendo borrador…</p>
  if(draft.stage||draft.discountTicket)return <><GuideIntro item={opportunity}/><div className="field-notice">
    {draft.stage?"Ya hay una propuesta guardada para este cliente.":"Hay una solicitud de descuento vinculada al borrador."}
    <button onClick={open}>Revisar en Pedidos</button>
  </div></>
  const lines=draft.lines
  const calculate=(rows:DraftLine[],time=now)=>priceOrder(rows,catalog,island,time,policy,simulate)
  const base=calculate(lines)
  const additions=ideas.map(i=>({id:i.product.id,count:i.count}))
  const all=calculate([...lines,...additions])
  const openingSize=ideas.length===3&&ideas[1].label!=="Mejora el descuento"?2:1
  const opening=calculate([...lines,...additions.slice(0,openingSize)])
  const rates=all.rows.filter(line=>line.rate>0)
  const overLimit=all.rows.some(r=>r.manager)
  const valid=all.valid&&(!draft.delivery||draft.delivery>=catalog.date)
  const startingDraft=draft
  function search(text:string,nextGroup=group,nextMode=mode){
    start(undefined)
    if(historyList.current)historyList.current.open=false
    setGroup(nextGroup)
    setMode(nextMode)
    setQuery(text)
    pass([])
    setQuantities({})
    notify("")
    remember(undefined)
  }
  async function save(rows:DraftLine[],adding:number) {
    if(lock.current)return
    const time=Date.now()
    const fresh=calculate(rows,time)
    if(catalog.date!==santiagoDay(new Date(time)) || (adding&&(!valid||!fresh.valid))) {
      notify("Actualiza precios y stock antes de sumar.")
      return
    }
    lock.current=true
    wait(true)
    try {
      const next=await localDraft(login,seller,id,{...startingDraft,lines:rows})
      if(!sameLogin(login))return
      setDraft(next)
      remember(adding?{draft:startingDraft,query,passed,quantities,group,mode,startWith}:undefined)
      if(adding)start(undefined)
      if(adding===ideas.length&&adding>0){
        setGroup("")
        setMode("plan")
        setQuery("")
        pass([])
        setQuantities({})
      }
      if(!adding&&undo){
        setQuery(undo.query)
        pass(undo.passed)
        setQuantities(undo.quantities)
        start(undo.startWith)
        setMode(undo.mode)
        setGroup(undo.group)
      }
      notify(adding?"Guardado en el borrador":"Último cambio deshecho")
    }catch{
      setIssue("Cambio sin guardar. Revisa si el borrador cambió en otra pestaña o falta espacio.")
    }finally{
      wait(false)
      lock.current=false
    }
  }
  return <div className="guide">
    <GuideIntro item={opportunity} question={!ordered&&!expanded&&!ideas.length&&!lines.length&&!skip.length}>
      {!ordered&&!expanded&&valid&&ideas.length>0&&<FirstIdea idea={ideas[0]} order={all}
        disabled={busy} add={()=>save([...lines,additions[0]],1)}/>}
    </GuideIntro>
    {!expanded&&!ordered&&!ideas.length&&<small className="muted">
      {staleStock?"Actualiza con señal para confirmar stock y precios.":"Busca otro producto o revisa el catálogo."}
    </small>}
    {!expanded&&!ordered&&!!ideas.length&&!valid&&<small className="order-alert">Revisa el borrador antes de cotizar.</small>}
    <button className="guide-toggle" type="button" aria-expanded={expanded} disabled={busy} onClick={()=>expand(!expanded)}>
      {expanded?"Ocultar alternativas":"Buscar productos y alternativas"}
    </button>
    {expanded&&<>
    <input aria-label="Qué busca el cliente" type="search" placeholder="¿Qué busca? Ej. abarrotes, arroz…" value={query}
      onChange={e=>search(e.target.value)} autoComplete="off" disabled={busy}/>
    <div className="guide-filters">
      <select aria-label="Qué ofrecer" value={mode} disabled={busy}
        onChange={e=>search(query,group,e.target.value as GuideMode)}>
        <option value="plan">Para este cliente</option>
        <option value="known">Ya compró ({pool.counts.known})</option>
        <option value="lost">Recuperar ({pool.counts.lost})</option>
        <option value="new">Para probar ({pool.counts.new})</option>
      </select>
      <select aria-label="Categoría de productos" value={group} disabled={busy}
        onChange={e=>search("",e.target.value,mode)}>
        <option value="">Categorías</option>
        {pool.groups.map(([key,label])=><option key={key} value={key}>{label}</option>)}
        {group&&!pool.groups.some(([key])=>key===group)&&<option value={group}>{group}</option>}
      </select>
    </div>
    <div className="sales-line guide-context">
      {pool.known.length?<details className="guide-known" ref={historyList}>
        <summary>Ver historial ({pool.counts.known}) · {pool.counts.lost} para recuperar</summary>
        <small>Elige un producto para armar la propuesta desde ahí.</small>
        <div>{pool.known.map(({product,reason})=><button type="button" key={product.id} disabled={busy}
          onClick={()=>{search(query,group,"plan");start(product.id)}}>
          <b>{product.name} · {product.description}</b><small>{reason}</small>
        </button>)}</div>
      </details>:<small className="muted">Sin opciones del historial para este filtro</small>}
      {(query||group||mode!=="plan"||startWith)&&<button disabled={busy} onClick={()=>search("","","plan")}>Ver todo</button>}
    </div>
    </>}
    {!!lines.length&&<div className="guide-draft">
      <div className="sales-line"><b>Borrador · {lines.length} {lines.length===1?"producto":"productos"} · {base.valid?amount(base.gross):"Revisar"}</b>
        <button onClick={open} disabled={busy}>Ver pedido</button></div>
      <details><summary>Ver para digitar en Bsale</summary>
        <small className="muted">Últimos 6 dígitos · Toca para copiar el código completo. Confirma el formato.</small>
        {base.rows.map(r=><CopyProduct key={r.id} code={r.p?.bar_code}>
          <b>{codes(r.p?.bar_code)||r.p?.code||"Sin código"}</b> · {r.p?.name} {r.p?.description}
          <small>{units(r.count,r.p?.units_per_box)} · {r.count} un. en total · {amount(r.final)}</small>
        </CopyProduct>)}
      </details>
    </div>}
    <div className="sales-line" role="status">{notice}
      {undo&&<button disabled={busy} onClick={()=>save(undo.draft.lines,0)}>Deshacer</button>}
    </div>
    {expanded&&<>{!ideas.length?<div className="field-notice">
      {staleStock?<><b>Stock por confirmar · Consulta qué le queda</b>
        {profile.habitual.filter(h=>!lines.some(l=>l.id===h.variant_id)&&!skip.includes(h.variant_id)
          &&(!group||fold(h.product_type||"")===group)
          &&fold([h.product_type,h.product_name,h.variant].join(" ")).includes(category)).slice(0,3)
          .map(h=><p key={h.variant_id}>¿Cómo vas de {h.product_name} {h.variant}?</p>)}
        <small>Actualiza con señal antes de cotizar.</small></>:
        passed.length?"Ya viste las opciones disponibles.":query||group||mode!=="plan"?"Sin más coincidencias con precio y stock suficientes.":"Sin sugerencias con respaldo suficiente. Busca un producto o elige una categoría."}
      <button onClick={refresh}>Actualizar</button>
    </div>:<div className="guide-layout">
      {valid&&<Pitch ideas={ideas} base={base} opening={opening} all={all}/>}
      <div className="guide-products">
        {ideas.map((idea,index)=>{
          const {product:p,step,count,stock,price,previous}=idea
          const row=all.rows[lines.length+index]
          const adjust=(delta:number)=>setQuantities({...quantities,[p.id]:count+delta})
          const title=[p.name,p.description].filter(Boolean).join(" · ")
          return <article key={p.id}>
            <div className="sales-line"><strong className="guide-label">{idea.label}</strong><StockBadge stock={stock} box={p.units_per_box}/></div>
            <CopyProduct code={p.bar_code}>
              <b>{title}</b>
              <small className="muted">{idea.reason}</small>
              {previous&&<small className="muted">Última vez · {previous.last_purchase.split("-").reverse().join("/")}
                {!!previous.last_units&&" · "+units(Number(previous.last_units),p.units_per_box)}
                {Number(previous.last_paid)>0&&" a "+clp(Math.round(Number(previous.last_paid)))+" c/u"}</small>}
            </CopyProduct>
            <div className="sales-line"><span>{count} un. × {clp(price)}</span><b>{clp(Math.round(count*price))}</b></div>
            {valid&&row.rate>0&&<small className="sales-ok">Si lleva todo · {row.rate}% sugerido ≈ {clp(Math.round(row.final!/count))} c/u</small>}
            <div className="guide-controls">
              <button disabled={busy||count<=step} aria-label={"Restar "+title} onClick={()=>adjust(-step)}>−</button>
              <b>{units(count,p.units_per_box)}</b>
              <button disabled={busy||count+step>idea.maximum} aria-label={"Aumentar "+title} onClick={()=>adjust(step)}>+</button>
              <button disabled={busy} onClick={()=>omit([...skip,p.id])}>{previous?"Ya tiene":"Pasar"}</button>
              <button className="btn-primary" aria-label={"Sumar "+title} disabled={busy||!valid}
                onClick={()=>save([...lines,additions[index]],1)}>+ Sumar</button>
              {policy&&<button className="guide-link" onClick={()=>quote(p.id)}>Cotizar</button>}
            </div>
          </article>
        })}
        <div className="sales-actions">
          {pool.candidates.some(i=>!passed.includes(i.product.id)&&!additions.some(a=>a.id===i.product.id)
            &&(i.personal||i.local||i.fallback||lines.some(line=>pool.pairs.get(i.product.id)?.has(line.id))))&&
            <button disabled={busy} onClick={()=>{pass([...passed,...additions.map(a=>a.id)]);setQuantities({});start(undefined)}}>Otras ideas</button>}
          {(smaller||ideas.some(i=>i.count>i.step))&&<button disabled={busy} onClick={()=>{reduce(!smaller);setQuantities({})}}>{smaller?"Cantidad habitual":"Bajar el monto"}</button>}
        </div>
      </div>
      <div className="guide-total">
        {valid?<>
          <h3>Si acepta {ideas.length===1?"el producto":"los "+ideas.length+" productos"}</h3>
          {!!lines.length&&<p>Cambio en el pedido · {clp(all.gross!-base.gross!)}</p>}
          {all.saving>0&&<>
            <div className="sales-line"><span>Pedido a precio de lista</span><b>{clp(all.gross!+all.saving)}</b></div>
            {rates.map(r=><small key={r.id} className="sales-ok">{[r.p?.name,r.p?.description].filter(Boolean).join(" · ")} · {r.rate}% sugerido</small>)}
            <div className="sales-line sales-ok"><span>Ahorro estimado</span><b>{clp(all.saving)}</b></div>
          </>}
          {overLimit&&<small className="order-alert">Tope del vendedor. Para solicitar un descuento mayor, revisa Pedidos.</small>}
          <div className="sales-line"><b>Total estimado</b><b>{amount(all.gross)}</b></div>
          <small className="muted">Con impuestos · Descuentos sujetos a revisión de la OC.</small>
          {spend!=null&&all.gross!>spend&&<small className="order-alert">Supera su compra habitual de {clp(spend)}. Puedes bajar el monto.</small>}
          <button className="btn-primary" disabled={busy} onClick={()=>save([...lines,...additions],ideas.length)}>
            {ideas.length===1?"Sumar al borrador":"Sumar los "+ideas.length+" productos"}</button>
        </>:<p className="order-alert">Revisa stock, precios y fecha de entrega en Pedidos antes de cotizar.</p>}
      </div>
    </div>}
    {pool.low>0&&<small className="muted">{pool.low} {pool.low===1?"producto del historial quedó fuera":"productos del historial quedaron fuera"} por stock insuficiente en BC. Puedes revisar el catálogo en Pedidos.</small>}
    <div className="sales-actions">
      {passed.length>0&&<button onClick={()=>{pass([])}}>Primeras ideas</button>}
      {skip.length>0&&<button onClick={()=>{omit(skip.slice(0,-1));pass([])}}>Deshacer descarte</button>}
    </div>
    </>}
  </div>
}
