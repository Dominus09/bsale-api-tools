"use client"
import {useEffect,useMemo,useRef,useState,type ReactNode} from "react"
import type {FieldCatalog,FieldProduct,SalesClientProfile} from "@/lib/api"
import {quoteAmounts,quoteTerms,type Counts,type DiscountPolicy,type LineKind} from "@/lib/discounts"
import {available,bonusFormat,currentPrice,fold,productLine,santiagoDay,suggestedQuantity,units,type suggestedMix} from "@/lib/sales-field"
import {ProductPhoto,clp} from "./sales-dashboard"
import {CopyProduct} from "./sales-barcode"

type Base={catalog:FieldCatalog;island:boolean;net:boolean;now:number}
type Mix=ReturnType<typeof suggestedMix>
type Search=Base&{suggestions:Mix;selected?:number;pick:(id:number)=>void}

export function QuoteSearch({catalog,suggestions,island,net,now,selected,pick}:Search){
  const [q,setQ]=useState("")
  const index=useMemo(()=>catalog.items.map(item=>({
    item,text:fold([item.name,item.description,item.category,item.code,item.bar_code].join(" "))
  })),[catalog.items])
  const term=fold(q)
  const words=term.split(/\s+/)
  const rows=term?index.filter(r=>words.every(w=>r.text.includes(w))).map(({item})=>{
    const stock=available(item,now)
    const amount=currentPrice(item,island,net,now)
    const exact=term===fold(item.bar_code||"")||term===fold(item.code||"")
    return {item,stock,amount,priority:exact?2:amount!=null&&(stock??0)>0?1:0}
  }).sort((a,b)=>b.priority-a.priority):[]
  function choose(id:number){pick(id);setQ("")}
  const more=suggestions.filter(r=>r.product.id!==selected)
  return <div className="quote-search">
    <input type="search" placeholder="Producto, formato o código de barras" aria-label="Buscar para cotizar"
      value={q} onChange={e=>setQ(e.target.value)} onKeyDown={e=>{
        if(e.key==="Enter"&&(rows.length===1||rows[0]?.priority===2&&rows[1]?.priority!==2)){
          e.preventDefault();choose(rows[0].item.id);e.currentTarget.blur()
        }
      }}/>
    {term?<div className="quote-matches">
      <small role="status">{!rows.length?"Sin coincidencias":rows.length>8?"Primeros 8 resultados · Afina la búsqueda":rows.length+" resultados"}</small>
      {rows.slice(0,8).map(({item,stock,amount})=><button key={item.id} onClick={()=>choose(item.id)}>
        <ProductPhoto url={item.photo}/><strong>{item.name}</strong> {item.description}
        <small className="muted">{item.category} · {item.bar_code||item.code||item.id}</small>
        <small>{amount==null?"Precio por confirmar":clp(amount)} · {stock==null?"Stock por confirmar":stock<=0?"Agotado":units(stock,item.units_per_box)+" BC"}</small>
      </button>)}
    </div>:more.length>0&&<details className="quote-matches" key={selected}>
      <summary>Más sugerencias para este cliente · {more.length}</summary>
      {more.map(({product:item,reason})=><button key={item.id} onClick={()=>choose(item.id)}>
        <ProductPhoto url={item.photo}/><strong>{item.name}</strong> {item.description}
        <small className="offer-reason">{reason}</small>
      </button>)}
    </details>}
  </div>
}

type Prices=ReturnType<typeof quoteAmounts>
function PricesView({prices,size}:{prices:Prices;size:number|null}){
  const {unit,box}=prices
  const saving=box?.saving??unit.saving
  return <>
    <div className="quote-prices">
      <div><small>Por unidad</small>{unit.saving>0&&<s>{clp(unit.list)}</s>}<b>{clp(unit.final)}</b></div>
      {box&&<div><small>Caja × {size}</small>{box.saving>0&&<s>{clp(box.list)}</s>}<b>{clp(box.final)}</b></div>}
    </div>
    {saving>0&&<strong className="sales-ok">Ahorras {clp(saving)} por {box?"caja":"unidad"}</strong>}
  </>
}

// This dialog receives only public values. If a refresh changes the proposal,
// keep the screen opaque until the seller explicitly returns.
type Presentation={name:string;description:string;category:string|null;photo:string|null;size:number|null;prices:Prices;net:boolean}
function PresentationView({data,valid,close}:{data:Presentation;valid:boolean;close:()=>void}){
  const dialog=useRef<HTMLDialogElement>(null)
  useEffect(()=>{dialog.current?.showModal()},[])
  return <dialog ref={dialog} className="customer-quote" aria-label="Precio para el cliente" onClose={close}>
    <div className="customer-sheet">
      <div className="sales-line"><strong>La Quillotana</strong><button onClick={()=>dialog.current?.close()}>Volver</button></div>
      {valid?<>
        <ProductPhoto url={data.photo}/>
        <div><small className="muted">{data.category}</small><h2>{data.name}</h2>{data.description}</div>
        <div className="price-board">
          <small>{data.net?"Precios netos · Sin impuestos":"Precios con impuestos"} · Para esta compra</small>
          <PricesView prices={data.prices} size={data.size}/>
        </div>
        <small className="muted">Valores referenciales en pesos. Precio final y disponibilidad al confirmar el pedido.</small>
      </>:<p>La cotización necesita una nueva revisión.</p>}
    </div>
  </dialog>
}

type Card=Base&{suggestions:Mix;item:FieldProduct;reason?:string;profile?:SalesClientProfile;ordered?:boolean
  p:DiscountPolicy;kind:LineKind|null;counts:Counts;setCounts:(c:Counts)=>void;children:ReactNode}
const countLabel=(kind:LineKind,n:number)=>n+" "+(kind==="bottles"?"un.":kind==="flour"?"cj. equiv.":n===1?"caja":"cajas")

export function QuoteCard({suggestions,catalog,item,reason,profile,ordered,p,kind,counts,setCounts,children,island,net,now}:Card){
  const [shown,present]=useState<{data:Presentation;key:string}|null>(null)
  const [review,confirm]=useState("")
  const [lastStep,remember]=useState<{from:Counts;to:Counts}|null>(null)
  const [changed,alertChanged]=useState(false)
  const stock=available(item,now)
  const price=currentPrice(item,island,net,now)
  const size=item.units_per_box
  const terms=kind?quoteTerms(p,counts,kind):null
  const rate=terms?.rate??0
  const line=terms?.line
  const byCase=kind==="boxes"||kind==="packs"||kind==="volume"
  const fullSize=size&&size>0&&Number.isSafeInteger(size)?size:null
  const quoteSize=fullSize&&stock!=null&&stock>=fullSize?fullSize:null
  const prices=price==null?null:quoteAmounts(price,quoteSize,rate)
  const required=byCase?(fullSize??Infinity)*(kind==="volume"?Math.max(1,counts.volume):1):1
  const ready=stock!=null&&stock>=required
  const suggestion=kind&&reason&&!ordered?suggestedQuantity(item,kind,stock,profile):null
  const key=JSON.stringify([item.id,price,net,island,size,counts,rate,kind,stock])
  function show(){
    const time=Date.now()
    if(!prices||!ready||santiagoDay(new Date(time))!==catalog.date||
      currentPrice(item,island,net,time)!==price||available(item,time)!==stock){
      alertChanged(true);return
    }
    if(rate>0&&review!==key){confirm(key);return}
    confirm("");alertChanged(false)
    const {name,description,category,photo}=item
    present({key,data:{name,description,category,photo,size,prices,net}})
  }
  const bonus=terms?.bonus
  const extra=useMemo(()=>bonus?catalog.items.find(candidate=>
    !!candidate.units_per_box&&(available(candidate,now)??0)>=bonus.counts.bonus*candidate.units_per_box&&
    currentPrice(candidate,island,net,now)!=null&&bonusFormat(candidate,p)):null,
    [catalog,bonus?.counts.bonus,island,net,now,p])
  const next=terms?.next
  const step=extra&&bonus?bonus:next
  const action=step&&kind&&price!=null&&ready&&
    (step===bonus||kind!=="volume"||!!size&&(stock??0)>=step.counts.volume*size)?step:null
  const companion=action&&action!==bonus&&kind&&kind!=="flour"&&kind!=="volume"?
    suggestions.find(({product,stock})=>{
      const multiple=kind==="bottles"?1:product.units_per_box
      return product.id!==item.id&&!!multiple&&multiple>0&&stock>=action.add*multiple&&
        currentPrice(product,island,net,now)!=null&&productLine(product,p)===kind
    })?.product:null
  const addOn=action===bonus?extra:companion
  const format=(product:FieldProduct)=>[product.name,product.description?.replace(/\s*\(SEC\s*\d+\)\s*$/i,"")].filter(Boolean).join(" ")
  const before=price!=null&&terms?.withoutBonus!=null&&terms.withoutBonus<rate?
    quoteAmounts(price,size,terms.withoutBonus).unit.final:null
  return <section className="quote-card" aria-label="Cotización">
    <CopyProduct key={item.id} code={item.bar_code}>
      <ProductPhoto url={item.photo}/>
      {reason&&<small className="offer-reason">{reason}</small>}
      <small className="muted">{item.category} · {item.bar_code||item.code||item.id}</small>
      <strong>{item.name}</strong> {item.description}
      <small className={ready?"sales-ok":"sales-amber"}>{stock==null?"Stock BC por confirmar":stock<=0?"Sin stock en BC":units(stock,size)+" en BC · Referencial"}</small>
    </CopyProduct>
    {ordered?<small className="sales-amber">Ya tiene un pedido hoy. Revisa su OC antes de sumar productos.</small>:
      profile&&!profile.coverage.recent_complete&&<small className="sales-amber">Historial parcial · Confirma qué le queda antes de reponer.</small>}
    {kind?<>
      {suggestion&&!counts[kind]&&<button className="try-count" onClick={()=>setCounts({...counts,[kind]:suggestion.count})}>
        {suggestion.limited?"Probar según stock":suggestion.repeat?"Probar reposición":"Probar este formato"} · {countLabel(kind,suggestion.count)}
      </button>}
      {children}
    </>:<small className="sales-amber">Solo precio de lista · Producto excluido o grupo por confirmar.</small>}
    {prices?<div className="price-board">
      <div aria-live="polite">
        <small>{net?"Neto · Sin impuestos":"Bruto · Con impuestos"} · {rate?<b className="sales-ok">{rate}% autorizado para el mix</b>:"Precio de lista"}</small>
        <PricesView prices={prices} size={size}/>
      </div>
      {line?.manager&&<small className="sales-amber">El {line.rate}% necesita aprobación de Gerencia y factura. Se muestra el máximo del vendedor.</small>}
      {before!=null&&<small>Sin comodín, {clp(before)} por unidad.</small>}
      {ready?<>
        {review===key&&rate>0?<div className="quote-check">
          <small>¿Confirmas que participa en {line?.label} y que el mix cumple las condiciones? Excluye ofertas y remates.</small>
          <button className="btn-primary" onClick={show}>Confirmar y mostrar</button>
          <button onClick={()=>confirm("")}>Cancelar</button>
        </div>:<button className="btn-primary" onClick={show}>Mostrar al cliente</button>}
        {changed&&<small role="alert">Revisa precio y stock antes de continuar.</small>}
      </>:<small className="sales-amber">{stock==null?"Actualiza el stock para mostrar el precio.":byCase&&!fullSize?"Falta confirmar las unidades por caja.":"Stock insuficiente para esta presentación."}</small>}
    </div>:<small className="sales-amber">Precio por confirmar · Actualiza esta lista con conexión.</small>}
    {lastStep?.to===counts&&<button onClick={()=>{setCounts(lastStep.from);remember(null)}}>Deshacer simulación</button>}
    {action&&kind&&price!=null&&!ordered&&<button className="try-count" onClick={()=>{
      remember({from:counts,to:action.counts});setCounts(action.counts)
    }}>
      <small>{addOn?"Prueba con "+countLabel(action===bonus?"boxes":kind,action.add)+" más de "+format(addOn):
        "Suma "+countLabel(kind,action.add)+(kind==="volume"?" de este formato":" al grupo")}</small>
      Simular {clp(quoteAmounts(price,size,action.rate).unit.final)} por unidad · {action.rate}%
    </button>}
    {prices&&ready&&<small className="pitch">“{rate?"Con este pedido, ":""}{format(item)} te queda a {clp(prices.unit.final)} {net?"netos":"con impuestos"} por unidad{prices.box?" y a "+clp(prices.box.final)+" la caja de "+size:""}.”</small>}
    {terms&&kind&&price!=null&&<details className="quote-compare">
      <summary>Comparar precios y tramos</summary>
      <table><thead><tr><th>Compra</th><th>Dto.</th><th>Unidad</th>{prices?.box&&<th>Caja</th>}</tr></thead>
      <tbody>{[{min:0,rate:0,special:false,manager:false},...terms.levels].map(row=>{
        const comparison=quoteAmounts(price,quoteSize,row.rate)
        return <tr key={String(row.special)+row.rate} className={row.manager?"sales-amber":before==null&&row.rate===rate&&row.special===!!line?.preapproved?"sales-ok":""}>
          <td>{row.rate?countLabel(kind,row.min):"Lista"}{row.manager&&<small>Gerencia + factura</small>}{row.special&&<small>Solo este formato</small>}</td>
          <td>{row.rate}%</td><td>{clp(comparison.unit.final)}</td>{comparison.box&&<td>{clp(comparison.box.final)}</td>}
        </tr>
      })}</tbody></table>
      <small className="muted">Mínimos del grupo sin comodín. Montos estimados, sujetos al redondeo de Bsale.</small>
    </details>}
    {shown&&<PresentationView data={shown.data} valid={shown.key===key&&ready} close={()=>present(null)}/>}
  </section>
}
