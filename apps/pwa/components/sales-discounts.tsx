"use client"
import {useState} from "react"
import {checkRecovery,type SalesClientProfile,type SalesStrategy} from "@/lib/api"
import {emptyCounts,simulate,type Counts,type DiscountPolicy} from "@/lib/discounts"

type Props={action:SalesStrategy;profile?:SalesClientProfile;day:string}
const panel={display:"grid",gap:10,padding:12,borderRadius:14,background:"var(--surface-2)"}
const input={width:"100%",fontSize:16,background:"var(--surface)",color:"inherit",borderRadius:10,border:"1px solid var(--border)",padding:10,minHeight:44}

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

function Calculator({p}:{p:DiscountPolicy}){
  const [counts,set]=useState<Partial<Record<keyof Counts,string>>>({})
  const fields:[keyof Counts,string][]=[["boxes","01 · Cajas generales"+(p.volume_enabled?" (sin maletas ni producto especial)":" (sin maletas)")],
    ["packs","Maletas de cerveza ×12, ×18 o ×24"]]
  if(p.volume_enabled)fields.push(["volume",p.volume_label+" · cajas"])
  fields.push(["flour","02 · Harinas en cajas equivalentes"],["bottles","03 · Licores y vinos en unidades"],["bonus",p.bonus_label+" · cajas"])
  const c={...emptyCounts}
  for(const [k] of fields)c[k]=Number(counts[k]||0)
  const result=simulate(p,c)
  function tip(label:string,t:typeof result.boxes,unit:string,cap:number){
    if(!t.raised&&t.rate>=cap)return null
    return <small style={{display:"block"}}>{label} · {t.raised?"Comodín aplicado":<>
      {t.next!=null&&<>Para {t.rate+1}% faltan {t.next} {unit}</>}
      {t.missing!=null&&<> o {t.missing} caja(s) más de {p.bonus_label}</>}
    </>}</small>
  }
  const general=c.boxes+(result.special?0:c.volume)
  return <details style={panel}>
    <summary style={{cursor:"pointer",fontWeight:700,padding:"6px 0"}}>Simular descuentos</summary>
    <div style={{display:"grid",gap:12,marginTop:8}}>
      <small>Ingresa cada cantidad una vez. Excluye productos sin descuento, ofertas y remates. Los resultados son de referencia y no modifican Bsale.</small>
      {p.volume_enabled&&<strong style={{color:"#7be1b1"}}>{p.volume_label} · Desde {p.volume_min} cajas, {p.volume_rate}% solo en ese formato. Suma al grupo 01.</strong>}
      <div style={{display:"grid",gridTemplateColumns:"repeat(auto-fit,minmax(min(100%,245px),1fr))",gap:10}}>
        {fields.map(([k,label])=><label key={k} style={{display:"grid",gridTemplateColumns:"1fr 78px",alignItems:"center",gap:8,fontSize:14}}>
          {label}<input style={input} type="text" inputMode="numeric" placeholder="0" value={counts[k]??""}
            onChange={e=>{const v=e.target.value;if(/^\d{0,5}$/.test(v))set(old=>({...old,[k]:v}))}}/>
        </label>)}
      </div>
      <small>El comodín no suma al volumen base. Las mismas cajas permiten un salto en 01 y 03 según cada tramo. Harinas excluidas. Tope del comodín como producto · {p.bonus_cap}%.</small>
      <div aria-live="polite" style={{display:"grid",gap:10}}>
        {result.total>0&&<strong>Grupo 01 · {result.total} cajas · Base {result.boxes.base}%</strong>}
        {result.lines.map(l=><div key={l.label} style={{borderTop:"1px solid var(--border)",paddingTop:8}}>
          <div className="sales-line"><strong>{l.label}</strong><strong style={{color:l.manager?"#ffda90":"#7be1b1",fontSize:22}}>{l.rate}%</strong></div>
          <small>{l.manager?"Requiere Gerencia y factura · Vendedor hasta "+l.authorized+"%":l.preapproved?"Volumen autorizado para el vendedor · Sin sumar otros descuentos":l.rate?"Vendedor · Boleta o factura":"Sin descuento por tramo"}</small>
        </div>)}
        {p.volume_enabled&&c.volume>0&&!result.special&&<small>Faltan {p.volume_min-c.volume} cajas de {p.volume_label} para el {p.volume_rate}%.</small>}
        {(general>0||c.packs>0)&&tip("Grupo 01",result.boxes,"caja(s)",general?p.boxes.length:p.pack_cap)}
        {c.flour>0&&tip("Harinas",result.flour,"caja(s) equivalentes",p.flour.length)}
        {c.bottles>0&&tip("Grupo 03",result.bottles,"unidad(es)",p.bottles.length)}
      </div>
      <button type="button" onClick={()=>set({})}>Limpiar cantidades</button>
    </div>
  </details>
}

export function DiscountTools(props:Props){
  const {action,day}=props
  if(!action.policy||day<action.starts_on||day>action.ends_on)return null
  return <div style={{display:"grid",gap:10}}><Recovery {...props}/><Calculator p={action.policy}/></div>
}
