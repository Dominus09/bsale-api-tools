"use client"
import {useContext,useEffect,useRef,useState} from "react"
import {getSalesClientProfile,type SalesClientProfile} from "@/lib/api"
import {bands,date,due,filters,label,matches,priority,select,type Case} from "@/lib/sales-recovery"
import {santiagoDay} from "@/lib/sales-field"
import {read,save} from "@/lib/sales-storage"
import {formatRutDisplay} from "@/lib/format-rut"
import {profileKey,useField} from "./sales-field-provider"
import {SalesProfile,useProfileNavigation} from "./sales-client-tools"
import {ContactContext,contactWhatsapp} from "./use-sales-contacts"
import {clp,whatsapp} from "./sales-dashboard"
import type {useRecovery} from "./use-recovery"

type Book=ReturnType<typeof useRecovery>
const field={minWidth:0,width:"100%",background:"var(--surface-2)",color:"var(--text)",border:"1px solid var(--border)",borderRadius:10,padding:10,minHeight:44}
const grid={display:"grid",gap:10,minWidth:0}
const assigned="Asignados por gerencia"
const when=(s:string)=>new Date(s).toLocaleString("es-CL",{timeZone:"America/Santiago",day:"2-digit",month:"2-digit",hour:"2-digit",minute:"2-digit"})
const channels={telefonico:"Llamada",whatsapp:"WhatsApp",terreno:"En el local"}
type Channel=keyof typeof channels

function Suggestion({row,online}:{row:Case;online:boolean}){
  const {login,agenda,pack}=useField()
  const code=agenda?.seller?.code,day=agenda?.date
  const [profile,set]=useState<SalesClientProfile>()
  useEffect(()=>{
    if(!login||!code)return
    const ctrl=new AbortController(),key=profileKey(code,row.id)
    async function load(){
      let v=await read<SalesClientProfile>(login!,key)
      if(v?.date!==day&&online&&!ctrl.signal.aborted){
        v=await getSalesClientProfile(row.id,ctrl.signal)
        if(!ctrl.signal.aborted&&v.client?.client_id===row.id&&v.date===day)await save(login!,key,v)
      }
      if(!ctrl.signal.aborted&&v?.date===day&&v?.client?.client_id===row.id)set(v)
    }
    void load().catch(()=>{})
    return ()=>ctrl.abort()
  },[code,login,day,online,row.id])
  const products=pack?.catalog.items
  const signal=profile?.buying_signals?.filter(s=>s.last_purchase===row.last&&Number.isInteger(s.last_units)&&Number(s.last_units)>0)
    .sort((a,b)=>b.purchases-a.purchases).find(s=>products?.some(p=>p.id===s.variant_id&&(p.available??0)>=s.last_units!))
  const product=products?.find(p=>p.id===signal?.variant_id)
  const units=signal?.last_units??0,sec=product?.units_per_box
  const amount=sec&&sec>1&&units%sec===0?(units/sec===1?"1 caja":units/sec+" cajas"):units+" un."
  return <div style={{background:"#123530",padding:13,borderRadius:12,color:"#eefefa"}}>
    <small className="sales-ok">Para empezar la conversación</small>
    <div>{product?"La última vez llevaste "+amount+" de "+product.name+" "+product.description+". ¿Te repongo lo mismo?":
      "¿Cómo andas de mercadería? ¿Qué te falta reponer esta semana?"}</div>
  </div>
}

function Result({row,channel,book,close}:{row:Case;channel:Channel;book:Book;close:(reason?:string)=>void}){
  const [choice,pick]=useState(""),[reason,choose]=useState(""),[next,change]=useState("")
  const [note,write]=useState(""),[error,fail]=useState(""),[busy,send]=useState(false)
  const lock=useRef(false)
  const {agenda}=useField()
  const missed=channel==="terreno"?"Local cerrado":"No responde"
  const retry=choice===missed||choice==="Solicita llamada"
  const options=[["Pedido tomado","Me hizo un pedido"],["declined","Hablamos y no compró"],["Solicita llamada","Me pidió que lo llame después"],
    [missed,channel==="terreno"?missed:"No respondió"],...(channel==="terreno"?[]:[["Número incorrecto","Número incorrecto"]])]
  const today=new Date(),later=new Date()
  later.setHours(18,0,0,0)
  const tomorrow=new Date()
  tomorrow.setDate(tomorrow.getDate()+1);tomorrow.setHours(10,0,0,0)
  const local=(d:Date)=>new Date(+d-d.getTimezoneOffset()*60000).toISOString().slice(0,16)
  async function submit(){
    if(lock.current)return
    const at=new Date(),day=santiagoDay(at)
    if(!agenda?.seller||agenda.date!==day)return fail("Cambió el día. Actualiza la jornada.")
    if(retry&&!(+new Date(next)>+at))return fail("Elige una hora futura.")
    lock.current=true;send(true);fail("")
    try{
      await book.record({client:row.id,body:{request_id:crypto.randomUUID(),seller:agenda.seller.code,expected_date:day,
        occurred_at:at.toISOString(),channel,status:choice===missed||choice==="Número incorrecto"?"not_done":"done",
        reason,note:note.trim(),follow_up:retry?santiagoDay(new Date(next)):null,follow_up_at:retry?new Date(next).toISOString():null}})
      close(reason)
    }catch{lock.current=false;send(false);fail("No se guardó. Revisa el espacio del equipo y la sesión.")}
  }
  return <div style={grid}>
    <div className="meta-row"><b className="sales-ok">{channels[channel]}</b><button className="btn" disabled={busy} onClick={()=>close()}>Cambiar</button></div>
    <strong>¿Cómo te fue?</strong>
    {options.map(([id,title])=><button key={id} disabled={busy} className="btn" style={{justifyContent:"space-between",textAlign:"left",...(choice===id?{color:"#86f2cb",background:"#123530",borderColor:"#5dd9ae"}:{})}}
      aria-pressed={choice===id} onClick={()=>{pick(id);choose(id==="declined"?"":id);change("");fail("")}}>{title}<span>{choice===id?"✓":"›"}</span></button>)}
    {choice==="declined"&&<select style={field} aria-label="Motivo" value={reason} onChange={e=>choose(e.target.value)}>
      <option value="">¿Por qué no compró?</option>
      {(book.data?.reached??[]).filter(s=>!["Solicita llamada","Pedido tomado"].includes(s)).map(s=><option key={s}>{s}</option>)}
    </select>}
    {choice==="Pedido tomado"&&<small>Ingresa el pedido en Bsale. La recuperación se confirma con la venta.</small>}
    {retry&&<><b>¿Cuándo reintentar?</b><div className="sales-actions">
      {later>today&&<button aria-pressed={next===local(later)} onClick={()=>change(local(later))}>Hoy, 18 h</button>}
      <button aria-pressed={next===local(tomorrow)} onClick={()=>change(local(tomorrow))}>Mañana, 10 h</button>
    </div><label>Otra hora · hora del equipo<input style={field} type="datetime-local" value={next} onChange={e=>change(e.target.value)}/></label></>}
    {choice&&<details open={reason==="Otro"}><summary>{reason==="Otro"?"Explica el motivo":"Agregar nota (opcional)"}</summary>
      <textarea style={field} aria-label="Nota" maxLength={400} value={note} onChange={e=>write(e.target.value)}/></details>}
    {error&&<small role="alert">{error}</small>}
    {choice&&<button className="btn btn-primary" disabled={busy||!reason||reason==="Otro"&&!note.trim()||retry&&!next}
      onClick={()=>void submit()}>Guardar y ver siguiente →</button>}
  </div>
}

export function RecoveryList({online,book,handled,verify}:{online:boolean;book:Book;handled:Set<number>;verify:(id:number)=>void}){
  const {pack,agenda,buyers}=useField(),contacts=useContext(ContactContext),profile=useProfileNavigation()
  const [q,search]=useState(""),[band,choose]=useState(""),[city,area]=useState(""),[state,filter]=useState(filters[0])
  const [edit,open]=useState<{row:Case;channel:Channel}>(),[notice,say]=useState(""),[wrong,flag]=useState<number>()
  const [skip,defer]=useState<number[]>([]),[selected,pin]=useState<number>(),[now,tick]=useState(Date.now)
  useEffect(()=>{const t=setInterval(()=>tick(Date.now()),15000);return ()=>clearInterval(t)},[])
  const {tasks,data}=book,day=agenda?.date??""
  const pending=new Map(tasks.filter(t=>Date.parse(t.deadline)>now).map(t=>[t.client_id,t]))
  const current=band||(pending.size?assigned:bands[0])
  const rows=book.rows??[]
  const base=select(rows,q,city,state,day)
  const list=base.filter(r=>current===assigned?pending.has(r.id):matches(r,current)).sort((a,b)=>
    Number(pending.has(b.id))-Number(pending.has(a.id))||priority(b,day)-priority(a,day)||(b.net??0)-(a.net??0)||a.name.localeCompare(b.name))
  const ready=(r:Case)=>due(r,day,now,handled.has(r.id)||!!buyers?.has(r.id))&&(!pending.get(r.id)?.reached_at||!!r.contact?.follow_up)
  const todo=list.filter(ready)
  const available=todo.filter(r=>!skip.includes(r.id))
  const row=edit?.row??list.find(r=>r.id===selected)??available[0]
  const task=row&&pending.get(row.id)
  const contact=row&&contacts?.byId.get(row.id)
  const phone=contact?contact.data.phone:pack?.portfolio.items.find(c=>c.client_id===row?.id)?.phone??agenda?.items.find(c=>c.client_bsale_id===row?.id)?.phone
  const digits=phone?.replace(/\D/g,"")??""
  const wa=contactWhatsapp(contact,whatsapp(phone))
  const reason=(r:Case)=>handled.has(r.id)?"Atendido en ruta":r.ordered||buyers?.has(r.id)?"Con OC hoy":r.contact?.follow_up_at?"Reintentar "+when(r.contact.follow_up_at):r.contact?.reason||label(r.contact)
  function reset(){pin(undefined);defer([]);say("")}
  function start(channel:Channel){if(row){window.scrollTo(0,0);open({row,channel});say("");flag(undefined)}}
  if(profile.id!=null)return <SalesProfile id={profile.id} ordered={rows.find(r=>r.id===profile.id)?.ordered} onBack={profile.back}/>
  return <div style={grid}>
    {!edit&&<details className="card"><summary>Mis clientes · {current} ({list.length})</summary>
      <div style={{...grid,marginTop:12}}>
        <input style={field} placeholder="Nombre o RUT" aria-label="Buscar en recuperación" value={q} onChange={e=>{search(e.target.value);reset()}}/>
        <select style={field} value={current} aria-label="Días sin compra" onChange={e=>{choose(e.target.value);reset()}}>
          <option value={assigned}>{assigned} ({base.filter(r=>pending.has(r.id)).length})</option>
          {bands.map(b=><option key={b} value={b}>{b} ({base.filter(r=>matches(r,b)).length})</option>)}
        </select>
        <select style={field} aria-label="Comuna" value={city} onChange={e=>{area(e.target.value);reset()}}><option value="">Toda la ruta</option>
          {Array.from(new Set(rows.map(r=>r.city))).sort().map(c=>c&&<option key={c}>{c}</option>)}</select>
        <select style={field} aria-label="Gestiones" value={state} onChange={e=>{filter(e.target.value);reset()}}>{filters.map(s=><option key={s}>{s}</option>)}</select>
        <div style={{...grid,maxHeight:250,overflowY:"auto"}}>{list.map(r=><button className="btn" style={{display:"grid",textAlign:"left"}} key={r.id}
          onClick={e=>{pin(r.id);say("");e.currentTarget.closest("details")!.open=false}}>{r.name}<small>{r.city} · {ready(r)?"Por contactar":reason(r)}</small></button>)}</div>
        <button className="btn" disabled={!online} onClick={book.refresh}>Actualizar</button>
      </div>
    </details>}
    {book.error&&<p role="alert">{book.error}</p>}
    {!data&&<p>{online&&!book.error?"Preparando clientes…":"Conéctate para descargar los clientes de hoy."}</p>}
    {notice&&<small role="status" className="sales-ok">{notice}</small>}
    {wrong&&<button className="btn" onClick={()=>verify(wrong)}>Revisar número en Verificación</button>}
    {!edit&&data&&<div style={{...grid,gap:4}}>
      <div className="meta-row"><b>{todo.length} por contactar</b><small>{list.length} en este grupo</small></div>
      {!!list.length&&<progress aria-label="Sin acción pendiente" style={{width:"100%",height:7,accentColor:"#65dfb5"}} max={list.length} value={list.length-todo.length}/>}
    </div>}
    {data&&!row&&<section className="card" style={grid}>
      <strong>{todo.length?"Los demás quedaron para después":list.length?"Al día en este grupo":"Sin clientes en este filtro"}</strong>
      {todo.length>0&&<button className="btn" onClick={reset}>Retomar pendientes</button>}
      {list.filter(r=>r.contact?.follow_up_at&&Date.parse(r.contact.follow_up_at)>now).sort((a,b)=>a.contact!.follow_up_at!.localeCompare(b.contact!.follow_up_at!)).slice(0,3).map(r=><small key={r.id}>{r.name} · {reason(r)}</small>)}
      {current===assigned&&<button className="btn" onClick={()=>{choose(bands[0]);reset()}}>Ver otros clientes</button>}
    </section>}
    {row&&<article key={row.id} className="card" style={{...grid,overflowWrap:"anywhere"}}>
      {!edit&&task&&<small className="sales-ok">Gerencia · Hasta {when(task.deadline)}</small>}
      <strong style={{fontSize:20}}>{row.name}</strong>
      <small className="muted">{row.city} {row.rut&&"· RUT "+formatRutDisplay(row.rut)}</small>
      {handled.has(row.id)||!edit&&!ready(row)?<>
        <b>{reason(row)}</b><button className="btn" onClick={()=>{open(undefined);pin(undefined)}}>Volver a pendientes</button>
      </>:edit?<Result row={row} channel={edit.channel} book={book} close={result=>{
        open(undefined);tick(Date.now())
        if(result){pin(undefined);defer(ids=>ids.filter(id=>id!==row.id));say("Guardado en el equipo · "+row.name+" · "+result);if(result==="Número incorrecto")flag(row.id)}
        else pin(row.id)
        window.scrollTo(0,0)
      }}/>:<>
        <b style={{color:"#ffd197"}}>{row.days==null?"Sin historial":(row.uncertain?"Por confirmar · ":row.days>=45?"Perdido · ":"")+row.days+" días sin compra"}</b>
        {row.last&&<small>Última compra · {date(row.last)} · {clp(row.net)} neto{row.cadence?" · Cada "+row.cadence+" días habitualmente":""}</small>}
        {row.contact&&<small>{label(row.contact)} · {row.contact.reason} {row.contact.note}</small>}
        <Suggestion row={row} online={online}/>
        <div className="sales-actions">
          {/^(?:56)?[2-9]\d{8}$/.test(digits)&&<a className="btn btn-primary" href={"tel:+56"+digits.slice(-9)} onClick={()=>start("telefonico")}>Llamar</a>}
          {wa&&<a className="btn" href={wa} target="_blank" rel="noopener noreferrer" onClick={()=>start("whatsapp")}>WhatsApp</a>}
          <button onClick={()=>start("terreno")}>Estoy en el local</button>
        </div>
        {!digits&&<button className="btn" onClick={()=>verify(row.id)}>Completar teléfono</button>}
        <details><summary>Ya lo contacté</summary><div className="sales-actions">
          <button onClick={()=>start("telefonico")}>Por llamada</button><button onClick={()=>start("whatsapp")}>Por WhatsApp</button></div></details>
        <div className="sales-actions"><button onClick={()=>profile.open(row.id)}>Ver ficha</button>
          <button onClick={()=>{defer(ids=>[...ids,row.id]);pin(undefined);say("")}}>Dejar para después ›</button></div>
      </>}
    </article>}
    {!edit&&available.some(r=>r!==row)&&<small>Siguiente · {available.find(r=>r!==row)?.name}</small>}
  </div>
}
