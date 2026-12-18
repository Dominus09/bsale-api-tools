"use client"
import {useContext,useEffect,useState} from "react"
import {getRecovery,saveRecovery} from "@/lib/api"
import {bands,date,filters,label,matches,priority,select,type Recovery,type Case} from "@/lib/sales-recovery"
import {formatRutDisplay} from "@/lib/format-rut"
import {useField} from "./sales-field-provider"
import {SalesProfile,useProfileNavigation} from "./sales-client-tools"
import {ContactContext,contactWhatsapp} from "./use-sales-contacts"
import {clp,whatsapp} from "./sales-dashboard"

const field={minWidth:0,width:"100%",background:"var(--surface-2)",color:"var(--text)",border:"1px solid var(--border)",borderRadius:10,padding:10,minHeight:44}
const grid={display:"grid",gap:10,minWidth:0}
function Result({row,data,close,online}:{row:Case;data:Recovery;close:(saved:boolean)=>void;online:boolean}){
  const [done,set]=useState(true),[busy,send]=useState(false),[error,fail]=useState("")
  const [ticket]=useState(()=>crypto.randomUUID())
  const [reason,choose]=useState("")
  return <form style={grid} onSubmit={async e=>{
    e.preventDefault()
    const form=new FormData(e.currentTarget)
    send(true);fail("")
    try{
      await saveRecovery(row.id,{request_id:ticket,seller:data.seller,expected_date:data.date,channel:form.get("channel"),
        status:done?"done":"not_done",reason,note:form.get("note"),follow_up:form.get("next")||null})
      close(true)
    }catch(e){fail(e instanceof Error?e.message:"Revisa la conexión y vuelve a intentar.");send(false)}
  }}>
    <label>Canal<select style={field} name="channel"><option value="telefonico">Llamada</option><option value="whatsapp">WhatsApp</option><option value="terreno">Visita</option></select></label>
    <select style={field} aria-label="Resultado" value={done?"yes":"no"} onChange={e=>{set(e.target.value==="yes");choose("")}}>
      <option value="yes">Hablé con el cliente</option><option value="no">No logré contactarlo</option>
    </select>
    <select style={field} aria-label="Motivo" required value={reason} onChange={e=>choose(e.target.value)}>
      <option value="">{done?"¿Por qué no compró?":"¿Qué ocurrió?"}</option>
      {(done?data.reached:data.missed).map(v=><option key={v}>{v}</option>)}
    </select>
    <textarea style={field} aria-label="Observación" name="note" required={reason==="Otro"} maxLength={400} placeholder="Detalle o acuerdo con el cliente"/>
    <label>Volver a contactar (opcional)<input style={field} type="date" name="next" min={data.date}/></label>
    <small>Esta gestión queda en Recuperar. La visita de ruta se marca aparte.</small>
    {error&&<p role="alert">{error}</p>}
    <button className="btn btn-primary" disabled={busy||!online}>{online?"Guardar gestión":"Sin conexión"}</button>
    <button className="btn" disabled={busy} type="button" onClick={()=>close(false)}>Cancelar</button>
  </form>
}

export function RecoveryList({online,buyers}:{online:boolean;buyers?:Set<number>}){
  const {pack,agenda}=useField(),contacts=useContext(ContactContext),profile=useProfileNavigation()
  const [remote,set]=useState<Recovery>(),[error,fail]=useState(false),[rev,refresh]=useState(0)
  const [q,search]=useState(""),[band,choose]=useState(bands[0]),[city,area]=useState(""),[state,filter]=useState(filters[0])
  const [edit,open]=useState<number>(),[notice,say]=useState(""),[limit,more]=useState(25)
  const code=agenda?.seller?.code
  useEffect(()=>{
    const c=new AbortController()
    if(online)getRecovery(c.signal).then(v=>{if(!c.signal.aborted){set(v);fail(false)}}).catch(()=>{if(!c.signal.aborted)fail(true)})
    return ()=>c.abort()
  },[rev,online,code])
  const data=remote?.seller===code&&remote?.date===agenda?.date?remote:undefined
  const local:Case[]=!data&&pack&&(!online||error)?pack.portfolio.items.filter(c=>c.days_without_purchase==null||c.days_without_purchase>=4).map(c=>({
    id:c.client_id,name:c.display_name,city:c.city,rut:c.rut??null,days:c.days_without_purchase,last:c.last_purchase,net:c.last_net,
    cadence:null,contact:null,ordered:!!buyers?.has(c.client_id),uncertain:pack.portfolio.coverage.closed<pack.portfolio.coverage.expected
  })):[]
  const rows=data?.items??local,day=data?.date??pack?.portfolio.date??""
  const base=select(rows,q,city,data?state:filters[0],day)
  const list=base.filter(r=>matches(r,band)).sort((a,b)=>priority(b,day)-priority(a,day)||(b.net??0)-(a.net??0)||a.name.localeCompare(b.name))
  if(profile.id!=null)return <SalesProfile id={profile.id} ordered={rows.find(r=>r.id===profile.id)?.ordered} onBack={profile.back}/>
  return <div style={grid}>
    <section className="card" style={grid}>
      <div className="meta-row"><strong>Recuperar clientes</strong><button className="btn" disabled={!online||!!edit} onClick={()=>refresh(n=>n+1)}>Actualizar</button></div>
      <small className="muted">BC · Desde 4 días sin compra. Perdidos desde 45 días.</small>
      {(!online||error)&&<p role="status">{data?"Última consulta disponible.":pack?"Copia de 180 días sin gestiones recientes. Verifica en Bsale.":"Sin datos disponibles."} Conéctate y actualiza para registrar.</p>}
      {online&&!error&&!data&&<p>Consultando compras…</p>}
      <input style={field} disabled={!!edit} placeholder="Nombre o RUT" aria-label="Buscar en recuperación" value={q} onChange={e=>search(e.target.value)}/>
      <select disabled={!!edit} style={field} value={band} aria-label="Días sin compra" onChange={e=>{choose(e.target.value);more(25)}}>
        {bands.map(b=><option key={b} value={b}>{b} ({base.filter(r=>matches(r,b)).length})</option>)}
      </select>
      <div style={{display:"grid",gridTemplateColumns:"1fr 1fr",gap:6}}>
        <select disabled={!!edit} style={field} aria-label="Comuna" value={city} onChange={e=>area(e.target.value)}><option value="">Toda la ruta</option>
          {Array.from(new Set(rows.map(r=>r.city))).sort().map(c=>c&&<option key={c}>{c}</option>)}</select>
        <select disabled={!!edit||!data} style={field} aria-label="Gestiones" value={state} onChange={e=>filter(e.target.value)}>{filters.map(s=><option key={s}>{s}</option>)}</select>
      </div>
      <small>{band==="Por confirmar"?"Faltan cierres de venta. Revisa Bsale antes de llamar.":band==="Sin historial"?"Sin ventas en el historial disponible. No se cuentan como perdidos.":"Primero los contactos vencidos y los perdidos."}</small>
      {notice&&<p role="status" className="sales-ok">{notice}</p>}
    </section>
    {data&&!list.length&&<p>Sin clientes en este filtro.</p>}
    {list.slice(0,limit).map(r=>{
      const contact=contacts?.byId.get(r.id),phone=contact?.data.phone??pack?.portfolio.items.find(c=>c.client_id===r.id)?.phone
      const wa=contactWhatsapp(contact,whatsapp(phone))
      return <article key={r.id} className="card" style={{...grid,overflowWrap:"anywhere"}}>
        <strong>{r.name}</strong>
        <small className="muted">{r.city} {r.rut&&"· RUT "+formatRutDisplay(r.rut)}</small>
        <b style={{color:r.ordered?"#83ebc6":"#ffb7c4"}}>{r.ordered?"Tiene OC hoy":r.days==null?"Sin historial":(r.uncertain?"Por confirmar · ":r.days>=45?"Perdido · ":"")+r.days+" días sin compra"}</b>
        {r.last&&<small>{date(r.last)} · {clp(r.net)} neto {r.cadence?"· Suele comprar cada "+r.cadence+" días":""}</small>}
        {data&&<div><div>{label(r.contact)}</div>{r.contact&&<small>{r.contact.reason||"Sin motivo registrado"} {r.contact.note}</small>}</div>}
        {r.contact?.follow_up&&<b>Contactar el {date(r.contact.follow_up)}</b>}
        <div className="sales-actions">
          <button disabled={!!edit} onClick={()=>profile.open(r.id)}>Ver ficha</button>
          {phone&&/^(?:56)?[2-9]\d{8}$/.test(phone.replace(/\D/g,""))&&<a className="btn" href={"tel:+56"+phone.replace(/\D/g,"").slice(-9)}>Llamar</a>}
          {wa&&<a className="btn" href={wa} target="_blank" rel="noreferrer">WhatsApp</a>}
        </div>
        {data&&edit===r.id?<Result row={r} data={data} online={online} close={saved=>{open(undefined);if(saved){say("Gestión guardada · "+r.name);refresh(n=>n+1)}}}/>:
          !r.ordered&&<button className="btn" disabled={!online||!data||!!edit||error} onClick={()=>{open(r.id);say("")}}>Registrar gestión</button>}
      </article>
    })}
    {list.length>limit&&<button className="btn" onClick={()=>more(n=>n+25)}>Ver más clientes</button>}
  </div>
}
