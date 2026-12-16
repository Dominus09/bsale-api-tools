"use client"
import {useEffect,useRef,useState} from "react"
import {santiagoDay} from "@/lib/sales-field"
import {useField} from "./sales-field-provider"
import {SalesIcon} from "./sales-navigation"
import {checkRecovery,type SalesClientProfile,type SalesStrategy} from "@/lib/api"
import {emptyCounts,simulate,type Counts,type DiscountPolicy} from "@/lib/discounts"

type Props={action:SalesStrategy;profile?:SalesClientProfile;day:string}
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

type Group="boxes"|"flour"|"bottles"
const groups=[["boxes","01","Cajas"],["flour","02","Harinas"],["bottles","03","Licores y vinos"]] as const
const dateLabel=(date:string)=>date.split("-").reverse().join("/")

function Calculator({p}:{p:DiscountPolicy}){
  const [group,select]=useState<Group>("boxes")
  const [c,set]=useState(emptyCounts)
  const [packs,showPacks]=useState(false)
  const [volume,showVolume]=useState(false)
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
  return <div className="quote">
    <div className="quote-groups" role="group" aria-label="Grupo a simular">
      {groups.map(([key,id,label])=><button key={key} aria-pressed={key===group} onClick={()=>select(key)}>
        <small>{id}{amounts[key]>0?" · "+amounts[key]+(key==="bottles"?" un.":" cj."):""}</small>{label}
      </button>)}
    </div>
    <small className="muted">Cuenta cada producto una vez. Excluye ofertas, remates y productos sin descuento.</small>
    {group==="boxes"?<>
      {quantity("boxes","Cajas generales",p.volume_enabled?"Sin maletas ni formato especial":"Sin maletas")}
      {packs&&quantity("packs","Maletas de cerveza","×12, ×18 o ×24 · Tope "+p.pack_cap+"%")}
      {p.volume_enabled&&volume&&quantity("volume",p.volume_label+" · cajas","Suma al grupo 01")}
      {(!packs||p.volume_enabled&&!volume)&&<div className="quote-add">
        {!packs&&<button onClick={()=>showPacks(true)}>+ Maletas</button>}
        {p.volume_enabled&&!volume&&<button onClick={()=>showVolume(true)}>+ {p.volume_label}</button>}
      </div>}
    </>:group==="flour"?quantity("flour","Cajas equivalentes","Sin comodín"):quantity("bottles","Unidades","Licores y vinos")}
    <div className="quote-result" aria-live="polite">
      {result.lines.length>0&&<strong>Lo que puedes ofrecer</strong>}
      {result.lines.map((line,i)=><div key={i} className="quote-line">
        <div><b>{line.label}</b><small>{line.count} {line.label==="Licores y vinos"?"un.":line.label==="Harinas"?"cj. equiv.":line.count===1?"caja":"cajas"}</small></div>
        <strong className="sales-ok">{line.authorized}%</strong>
        {line.manager?<small className="sales-amber">Tramo del {line.rate}% · Requiere Gerencia y factura para superar el {line.authorized}%.</small>:
          line.preapproved?<small className="sales-ok">Volumen autorizado para el vendedor. Solo este formato, sin acumular.</small>:
          <small>{line.rate?"Vendedor · Boleta o factura":"Aún sin descuento"}</small>}
      </div>)}
      {group==="boxes"&&p.volume_enabled&&volume&&!result.special&&<small className="sales-amber">{p.volume_label} · {missing(p.volume_min-c.volume)} para el {p.volume_rate}% solo en ese formato.</small>}
      {!onlySpecial&&<div className="quote-step">
        <b>{groups.find(([key])=>key===group)?.[2]} · {label(n)}</b>
        {tier.raised&&tier.base<cap?<small>Comodín aplicado · Del {tier.base}% al {rate}% en este grupo, sujeto a topes.</small>:
          next!=null?<><small>{missing(next)}{crossingSpecial?" generales":""} para el tramo del {rate+1}%{rate+1>p.seller_cap?" · Requiere Gerencia y factura":""}</small>
            <progress max={n+next} value={n} aria-label="Avance al próximo tramo"/></>:
            <small>Tope del grupo alcanzado</small>}
      </div>}
    </div>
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
  if(!action.policy||day<action.starts_on||day>action.ends_on)return null
  return <div className="proposal">
    <small className="muted">Simulación · Vigente hasta el {dateLabel(action.ends_on)} · Sin envío a Bsale</small>
    <Calculator p={action.policy}/>
    <Recovery {...props}/>
    <details className="sales-detail">
      <summary>Condiciones de la estrategia</summary>
      <strong>Estrategia · {action.title}</strong>
      <p style={{whiteSpace:"pre-wrap"}}>{action.description}</p>
      {action.flyer&&<img src={action.flyer} alt={"Flyer de "+action.title}/>}
    </details>
  </div>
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
    <dialog className="quote-dialog" aria-label="Negociar" ref={dialog}>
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
