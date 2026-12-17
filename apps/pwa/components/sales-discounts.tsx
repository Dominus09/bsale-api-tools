"use client"
import {useEffect,useMemo,useRef,useState} from "react"
import {QuoteSearch,QuoteCard} from "./sales-quote"
import {useSalesProfile} from "./use-sales-profile"
import {santiagoDay,routeDeal,productLine,isMelinka,suggestedMix} from "@/lib/sales-field"
import {useField} from "./sales-field-provider"
import {SalesIcon} from "./sales-navigation"
import {checkRecovery,type SalesClientProfile,type SalesStrategy} from "@/lib/api"
import {emptyCounts,simulate,groupFor,type Group,type LineKind,type Counts,type DiscountPolicy} from "@/lib/discounts"

type Props={action:SalesStrategy;profile?:SalesClientProfile;day:string;ordered?:boolean;productId?:number;clientId?:number;net?:boolean}
const panel={display:"grid",gap:10,padding:12,borderRadius:14,background:"var(--surface-2)"}

function Recovery({action,profile,day}:Props){
  const [stage,setStage]=useState<"start"|"checked"|"done">("start")
  const [busy,setBusy]=useState(false)
  const [error,setError]=useState("")
  const p=action.policy
  if(!p?.recovery_enabled||profile?.date!==day||!profile.stats.last_purchase||
    (profile.stats.days_without_purchase??-1)<p.recovery_days)return null
  async function validate(){
    if(!profile?.stats.last_purchase||!p||busy)return
    setBusy(true);setError("")
    try{
      if(!navigator.onLine)throw Error("Recupera la señal para verificar el beneficio.")
      const result=await checkRecovery(profile.client.client_id,action,profile.stats.last_purchase,day,stage==="checked")
      if(result.rate!==p.recovery_rate||result.registered!==(stage==="checked"))throw Error("Actualiza la ficha.")
      setStage(result.registered?"done":"checked")
    }catch(e){
      setStage("start")
      setError(e instanceof Error?e.message:"No se confirmó. Vuelve a verificar antes de ofrecer.")
    }finally{setBusy(false)}
  }
  return <section style={{...panel,border:"1px solid #887044"}}>
    <strong style={{color:"#ffda90"}}>Recuperación · {profile.stats.days_without_purchase} días sin compra registrada</strong>
    {stage==="done"?<span role="status">Uso del {p.recovery_rate}% registrado. Ingresa el pedido en Bsale por separado.</span>:<>
      <span>Posible {p.recovery_rate}% en la primera compra. Un uso por período de inactividad. No acumulable con otros descuentos. Excluye ofertas y remates.</span>
      {stage==="start"?<small>Verifica con conexión los cierres, pedidos y usos anteriores antes de ofrecer.</small>:
        <small>Verificación favorable según los datos sincronizados de BC. Confirma solo al cerrar el acuerdo. Se consumirá el beneficio y no se enviará una orden.</small>}
      <button type="button" disabled={busy} onClick={()=>void validate()}>{busy?"Verificando…":stage==="start"?"Verificar beneficio":"Confirmar uso único"}</button>
      {stage==="checked"&&<button type="button" disabled={busy} onClick={()=>setStage("start")}>Cancelar</button>}
      {error&&<small role="alert">{error}</small>}
    </>}
  </section>
}

const groups=[["boxes","01","Cajas"],["flour","02","Harinas"],["bottles","03","Licores y vinos"]] as const
const dateLabel=(date:string)=>date.split("-").reverse().join("/")

type Simulation=Props&{p:DiscountPolicy;customer:number;city?:string|null;blocked:boolean}

function Calculator({p:basePolicy,profile,day,productId,customer,city,blocked,ordered,net:initialNet}:Simulation){
  const {pack,publications,refresh}=useField()
  const [now,clock]=useState(Date.now)
  const [net,basis]=useState(!!initialNet)
  const [selection,pick]=useState(productId)
  useEffect(()=>{
    const update=()=>clock(Date.now())
    const interval=setInterval(update,30000)
    document.addEventListener("visibilitychange",update)
    return ()=>{clearInterval(interval);document.removeEventListener("visibilitychange",update)}
  },[])
  const catalog=pack?.catalog.date===day&&pack.catalog.price_source==="raw-v2"&&!blocked?pack.catalog:null
  const island=!!catalog&&(isMelinka(catalog,customer,city)||isMelinka(catalog,customer,profile?.client.city))
  const mix=useMemo(()=>catalog&&profile?suggestedMix(profile,catalog,publications,now):[],
    [catalog,profile,publications,now])
  const product=catalog?.items.find(item=>item.id===selection)
  const deal=product&&routeDeal(product,basePolicy)
  const p=deal&&product?{...basePolicy,volume_enabled:true,volume_label:[product.name,product.description].filter(Boolean).join(" · "),
    volume_rate:deal.rate,volume_min:deal.minimum,volume_variant:product.id,volume_box:deal.box}:
    product?.mode&&basePolicy.actions?{...basePolicy,volume_enabled:false}:basePolicy
  const kind=product&&!product.restriction?productLine(product,p):null
  // Pin the first recommendation once. A refresh must never replace the product being discussed.
  useEffect(()=>{
    if(selection===undefined&&mix.length)pick(mix[0].product.id)
  },[selection,mix])
  const [group,select]=useState<Group>("boxes")
  const [c,set]=useState(emptyCounts)
  const [packs,showPacks]=useState(false)
  const [volume,showVolume]=useState(false)
  useEffect(()=>{
    if(kind)select(groupFor(kind))
    set(prev=>prev.volume?{...prev,volume:0}:prev)
  },[kind,selection])
  const result=simulate(p,c)
  const amounts={boxes:result.total,bottles:c.bottles,flour:c.flour}
  const tier=result[group]
  const n=amounts[group]
  function label(count:number){
    const unit=group==="boxes"?(count===1?"caja":"cajas"):group==="flour"?
      (count===1?"caja equivalente":"cajas equivalentes"):(count===1?"unidad":"unidades")
    return count+" "+unit
  }
  function missing(count:number){return (count===1?"Falta ":"Faltan ")+label(count)}
  const onlySpecial=group==="boxes"&&result.special&&!c.boxes&&!c.packs
  const onlyPacks=group==="boxes"&&c.packs>0&&!c.boxes&&(result.special||!c.volume)
  const cap=onlyPacks?p.pack_cap:p[group].length
  const rate=Math.min(cap,tier.rate)
  const next=rate<cap&&!onlySpecial&&!tier.raised?tier.next:null
  const bonusNeeded=next!=null?tier.missing:null
  // After the volume threshold this format gets its own rate, not the general one.
  const crossingSpecial=group==="boxes"&&p.volume_enabled&&!c.packs&&!c.boxes&&c.volume>0&&
    next!=null&&c.volume+next>=p.volume_min
  function quantity(k:keyof Counts,label:string,hint?:string){
    function update(value:number){
      if(Number.isSafeInteger(value)&&value>=0&&value<=99999)set(old=>({...old,[k]:value}))
    }
    return <div className="qty-row">
      <div><b>{label}</b>{hint&&<small className="muted">{hint}</small>}</div>
      <div className="qty-step">
        <button type="button" disabled={!c[k]} aria-label={"Restar "+label} onClick={()=>update(c[k]-1)}>−</button>
        <input aria-label={label} inputMode="numeric" placeholder="0" value={c[k]||""}
          onFocus={e=>e.target.select()} onChange={e=>{if(/^\d{0,5}$/.test(e.target.value))update(Number(e.target.value))}}/>
        <button type="button" disabled={c[k]>=99999} aria-label={"Sumar "+label} onClick={()=>update(c[k]+1)}>+</button>
      </div>
    </div>
  }
  const inputs:Record<LineKind,React.ReactNode>={
    boxes:quantity("boxes","Cajas generales",p.volume_enabled?"Todo el mix, sin maletas ni formato especial":"Todo el mix, sin maletas"),
    packs:quantity("packs","Maletas de cerveza","×12, ×18 o ×24 · Tope "+p.pack_cap+"%"),
    volume:quantity("volume",p.volume_label+" · cajas","Suma al grupo 01"),
    bottles:quantity("bottles","Unidades","Mix de licores y vinos"),
    flour:quantity("flour","Cajas equivalentes","Sin comodín")
  }
  const hasPacks=packs||kind==="packs"||c.packs>0
  const hasVolume=volume||kind==="volume"||c.volume>0
  return <div className="quote">
    {catalog?<>
      <QuoteSearch catalog={catalog} suggestions={mix} island={island} now={now} net={net} selected={selection} pick={pick}/>
      {product?<div className="quote-product">
        <div className="sales-line">
          <strong>{island?"Melinka":"Ruta Facturas"}</strong>
          <div className="sales-actions">{[false,true].map(value=><button key={String(value)} aria-pressed={net===value} onClick={()=>basis(value)}>{value?"Neto":"Bruto"}</button>)}</div>
        </div>
        {product.mode&&(product.mode==="pending"||product.conflict||product.restriction)&&<p className="sales-amber">{product.restriction==="total"?"0% · No suma volumen":product.restriction==="volume"?"0% · Solo suma volumen al pedido":"Precio de lista · Revisar clasificación o SEC"}</p>}
        <QuoteCard key={product.id} suggestions={mix} item={product} kind={kind} p={p} catalog={catalog} net={net} island={island} now={now}
          counts={c} setCounts={set} profile={profile} ordered={ordered} reason={mix.find(row=>row.product.id===selection)?.reason}>
          {kind&&inputs[kind]}
        </QuoteCard>
        <button className="quote-remove" onClick={()=>pick(0)}>Quitar producto y mantener el mix</button>
      </div>:!!selection&&<small className="sales-amber">Esta variante ya no está disponible. Busca otro producto.</small>}
    </>:<div className="sales-line"><small>Actualiza el catálogo y la cartera de hoy para cotizar.</small>
      <button onClick={refresh}>Actualizar</button></div>}
    <div className="quote-groups" role="group" aria-label="Grupo a simular">
      {groups.map(([key,id,label])=><button key={key} aria-pressed={key===group} onClick={()=>select(key)}>
        <small>{id}{amounts[key]>0?" · "+amounts[key]+(key==="bottles"?" un.":" cj."):""}</small>{label}
      </button>)}
    </div>
    <small className="muted">Cuenta cada producto una vez. Excluye ofertas, remates y productos sin descuento.</small>
    {group==="boxes"?<>
      {kind!=="boxes"&&inputs.boxes}
      {hasPacks&&kind!=="packs"&&inputs.packs}
      {p.volume_enabled&&hasVolume&&kind!=="volume"&&inputs.volume}
      {(!hasPacks||p.volume_enabled&&!hasVolume)&&<div className="quote-add">
        {!hasPacks&&<button onClick={()=>showPacks(true)}>+ Maletas</button>}
        {p.volume_enabled&&!hasVolume&&<button onClick={()=>showVolume(true)}>+ {p.volume_label}</button>}
      </div>}
    </>:kind!==group&&inputs[group]}
    {(!product||!product.mode||!!kind)&&<div className="quote-result" aria-live="polite">
      {result.lines.length>0&&<strong>Lo que puedes ofrecer</strong>}
      {result.lines.map((line,i)=><div key={i} className="quote-line">
        <div><b>{line.label}</b><small>{line.count} {line.label==="Licores y vinos"?"un.":line.label==="Harinas"?"cj. equiv.":line.count===1?"caja":"cajas"}</small></div>
        <strong className="sales-ok">{line.authorized}%</strong>
        {line.manager?<small className="sales-amber">Tramo del {line.rate}% · Requiere Gerencia y factura para superar el {line.authorized}%.</small>:
          line.preapproved?<small className="sales-ok">Volumen autorizado para el vendedor. Solo este formato, sin acumular.</small>:
          <small>{line.rate?"Vendedor · Boleta o factura":"Aún sin descuento"}</small>}
      </div>)}
      {group==="boxes"&&p.volume_enabled&&hasVolume&&!result.special&&<small className="sales-amber">{p.volume_label} · {missing(p.volume_min-c.volume)} para el {p.volume_rate}% solo en ese formato.</small>}
      {!onlySpecial&&<div className="quote-step">
        <b>{groups.find(([key])=>key===group)?.[2]} · {label(n)}</b>
        {tier.raised&&tier.base<cap?<small>Comodín aplicado · Del {tier.base}% al {rate}% en este grupo, sujeto a topes.</small>:
          next!=null?<><small>{missing(next)}{crossingSpecial?" generales":""} para el tramo del {rate+1}%{rate+1>p.seller_cap?" · Requiere Gerencia y factura":""}</small>
            <progress max={n+next} value={n} aria-label="Avance al próximo tramo"/></>:
            <small>Tope del grupo alcanzado</small>}
      </div>}
    </div>}
    {group!=="flour"&&<div className="quote-bonus">
      {bonusNeeded!=null&&c.bonus+bonusNeeded<=99999&&<button onClick={()=>set({...c,bonus:c.bonus+bonusNeeded})}>
        Simular con comodín · +{bonusNeeded} {bonusNeeded===1?"caja":"cajas"} para el {rate+1}%{rate+1>p.seller_cap?" con Gerencia y factura":""}
      </button>}
      {quantity("bonus",p.bonus_label+" · cajas","Comodín para 01 y 03")}
      <details className="sales-detail">
        <summary>Cómo funciona el comodín</summary>
        <small className="muted">Las mismas cajas permiten subir un tramo en cada grupo si alcanzas el mínimo. No suman al volumen base. El descuento del propio producto tiene un tope de {p.bonus_cap}%.</small>
      </details>
    </div>}
    <button onClick={()=>{set(emptyCounts);showPacks(false);showVolume(false)}}>Limpiar cantidades</button>
  </div>
}

function Proposal(props:Props){
  const {action,day}=props
  const {pack,buyers}=useField()
  const [chosen,choose]=useState(props.clientId??0)
  const clients=useMemo(()=>[...(pack?.portfolio.items??[])].sort((a,b)=>a.display_name.localeCompare(b.display_name,"es")),[pack])
  const client=clients.find(r=>r.client_id===chosen)
  const {profile:loaded,error}=useSalesProfile(!props.profile&&client?chosen:0)
  const profile=props.profile??(loaded?.date===day?loaded:undefined)
  const customer=props.profile?.client.client_id??chosen
  if(!action.policy||day<action.starts_on||day>action.ends_on)return null
  return <div className="proposal">
    <small className="muted">Simulación · Vigente hasta el {dateLabel(action.ends_on)} · Sin envío a Bsale</small>
    {!props.profile&&pack&&<select aria-label="Cliente para negociar" value={chosen} onChange={e=>choose(Number(e.target.value))}>
      <option value={0}>Sin cliente · Ruta Facturas</option>
      {chosen>0&&!client&&<option value={chosen}>Vuelve a elegir el cliente</option>}
      {clients.map(c=><option key={c.client_id} value={c.client_id}>{c.display_name} · {c.city} · {c.client_id}</option>)}
    </select>}
    {chosen>0&&client&&!profile&&<small className="muted">{error?"Sin historial disponible. Busca un producto para cotizar.":"Buscando sugerencias…"}</small>}
    <Calculator {...props} ordered={props.ordered??buyers?.has(customer)} key={customer} p={action.policy} profile={profile} customer={customer} city={client?.city}
      blocked={!props.profile&&chosen>0&&!client}/>
    <Recovery {...props}/>
    <details className="sales-detail">
      <summary>Condiciones de la estrategia</summary>
      <strong>Estrategia · {action.title}</strong>
      <p style={{whiteSpace:"pre-wrap"}}>{action.description}</p>
      {action.flyer&&<img src={action.flyer} alt={"Flyer de "+action.title}/>}
    </details>
  </div>
}

export function ProductQuote({dismiss,...props}:Props&{dismiss:()=>void}){
  const dialog=useRef<HTMLDialogElement>(null)
  useEffect(()=>{dialog.current?.showModal()},[])
  return <dialog className="quote-dialog" aria-label="Cotizar" ref={dialog} onClose={e=>{if(e.target===e.currentTarget)dismiss()}}>
    <div className="quote-heading"><strong>{props.profile?.client.display_name||"Cotizar"}</strong>
      <button onClick={()=>dialog.current?.close()}>Cerrar</button></div>
    <Proposal {...props}/>
  </dialog>
}

export function DiscountTools(props:Props){
  const dialog=useRef<HTMLDialogElement>(null)
  const [opened,setOpened]=useState(false)
  const {action,day,profile}=props
  if(!action.policy||day<action.starts_on||day>action.ends_on)return null
  return <>
    <button type="button" className="btn-primary negotiate-open" onClick={()=>{setOpened(true);dialog.current?.showModal()}}>
      <SalesIcon id="negotiate"/>{profile?"Negociar":"Simular descuentos"}
    </button>
    <dialog className="quote-dialog" aria-label="Negociar" ref={dialog} onClose={e=>{if(e.target===e.currentTarget)setOpened(false)}}>
      <div className="quote-heading"><strong>{profile?.client.display_name||"Negociar"}</strong>
        <button onClick={()=>dialog.current?.close()}>Cerrar</button></div>
      {opened&&<Proposal {...props}/>}
    </dialog>
  </>
}

export function Negotiation(){
  const {publications,refresh}=useField()
  const [day,setDay]=useState(()=>santiagoDay())
  useEffect(()=>{
    const sync=()=>setDay(santiagoDay())
    const timer=setInterval(sync,30000)
    document.addEventListener("visibilitychange",sync)
    return ()=>{clearInterval(timer);document.removeEventListener("visibilitychange",sync)}
  },[])
  const action=publications?.date===day?publications.strategies.find(s=>s.policy&&s.starts_on<=day&&s.ends_on>=day):null
  return <section className="card">
    {action?<Proposal key={[action.id,action.revision,day].join(":")} day={day} action={action}/>:
      <><p>{publications?.date===day?"Sin descuentos vigentes para tu ruta.":"Descarga las estrategias de hoy con conexión para simular."}</p>
        <button onClick={refresh}>Actualizar estrategias</button></>}
  </section>
}
