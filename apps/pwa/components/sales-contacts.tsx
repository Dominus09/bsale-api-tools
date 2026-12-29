"use client"
import {useContext,useEffect,useRef,useState} from "react"
import type {SalesContact,ContactData} from "@/lib/api"
import {validPhone,pastedPhone,phoneStatus} from "@/lib/contact-phone"
import {ContactContext} from "./use-sales-contacts"
import {formatRutDisplay} from "@/lib/format-rut"
import {fold} from "@/lib/sales-field"

function Phone({label,value,change,error,fail}:{label:string;value:string;change:(s:string)=>void;error:string;fail:(s:string)=>void}){
  return <label>{label}
    <span className="phone-entry"><span className="phone-prefix">+56</span>
      <input type="tel" inputMode="numeric" autoComplete="off" placeholder="9 dígitos" value={value}
        aria-invalid={!!error||!!value&&!validPhone(value)} onPaste={e=>{
          e.preventDefault()
          const number=pastedPhone(e.clipboardData.getData("text"))
          if(number){change(number);fail("")}else fail("Número rechazado. Pega 9 dígitos, con o sin +56.")
        }} onChange={e=>{
          const s=e.target.value
          if(!/^[0-9]{0,9}$/.test(s)){fail("Ingreso rechazado. Solo 9 dígitos sin +56.");return}
          fail("");change(s)
        }}/>
    </span>
    {error?<small role="alert" className="order-alert">{error}</small>:value&&!validPhone(value)?
      <small className="order-alert">Usa 9 dígitos comenzando entre 2 y 9.</small>:null}
    {error&&<button type="button" onClick={()=>{change("");fail("")}}>Limpiar número</button>}
  </label>
}

function ContactIdentity({row}:{row:SalesContact}){
  const registered=row.registered_name?.trim().replace(/\s+/g," ")
  const distinct=registered&&fold(registered)!==fold(row.name.replace(/\s+/g," "))
  const rut=formatRutDisplay(row.rut)
  return <>
    {distinct&&<small className="registered-name">{registered}</small>}
    <small className="contact-id"><span>{rut?"RUT "+rut:"Sin RUT · ID "+row.id}</span> · {cityLabel(row)}</small>
  </>
}

function EditContact({row,close}:{row:SalesContact;close:()=>void}){
  const book=useContext(ContactContext)!
  const [primary,primaryError]=useState("")
  const [other,otherError]=useState("")
  const [data,set]=useState(row.data)
  const [error,fail]=useState("")
  const [busy,wait]=useState(false)
  const dialog=useRef<HTMLDialogElement>(null)
  const update=(v:Partial<ContactData>)=>set(old=>({...old,...v}))
  useEffect(()=>{const d=dialog.current!;d.showModal();return ()=>d.close()},[])
  const shared=validPhone(data.phone)&&book.items.some(other=>other.id!==row.id&&
    (other.data.phone===data.phone||other.data.alternate===data.phone))
  const changed=JSON.stringify(data)!==JSON.stringify(row.data)
  const invalid=!!data.phone&&!validPhone(data.phone)||!!data.alternate&&(!validPhone(data.alternate)||!data.phone||data.phone===data.alternate)
    ||data.phone!==row.data.phone&&!data.verified||data.whatsapp!=="none"&&!data[data.whatsapp]
  return <dialog ref={dialog} className="contact-dialog" onCancel={close} aria-label="Editar contacto">
    <div className="sales-line"><h2>{row.name}</h2><button onClick={close}>Cerrar</button></div>
    <ContactIdentity row={row}/>
    {row.original&&!row.data.phone&&<small className="order-alert">Revisar registro anterior · {row.original}</small>}
    <Phone error={primary} fail={primaryError} label="Teléfono para pedidos" value={data.phone} change={phone=>update({phone,verified:false})}/>
    {shared&&<small className="order-alert">Este número aparece en otro cliente de tu cartera. Confirma si comparten contacto.</small>}
    {validPhone(data.phone)&&<div className="sales-actions">
      <a className="btn" href={"tel:+56"+data.phone}>Llamar</a>
      <a className="btn" target="_blank" rel="noreferrer" href={"https://wa.me/56"+data.phone}>Abrir WhatsApp</a>
    </div>}
    <label className="verify"><input type="checkbox" disabled={!validPhone(data.phone)} checked={data.verified}
      onChange={e=>update({verified:e.target.checked})}/>Confirmé con el cliente que este es su número para pedidos</label>
    <Phone error={other} fail={otherError} label="Teléfono alternativo" value={data.alternate} change={alternate=>update({alternate,...(!alternate&&data.whatsapp==="alternate"?{whatsapp:"none" as const}:{})})}/>
    {data.phone&&data.alternate===data.phone&&<small className="order-alert">El alternativo debe ser distinto.</small>}
    <label>WhatsApp<select value={data.whatsapp} onChange={e=>update({whatsapp:e.target.value as ContactData["whatsapp"]})}>
      <option value="none">Sin confirmar</option><option value="phone" disabled={!validPhone(data.phone)}>Principal</option>
      <option value="alternate" disabled={!validPhone(data.alternate)}>Alternativo</option></select></label>
    <details className="contact-detail"><summary>Más datos del contacto</summary>
      <label>Quién hace los pedidos<input value={data.person} maxLength={100} onChange={e=>update({person:e.target.value})}/></label>
      <label>Mejor día y horario<input placeholder="Martes antes de las 11" value={data.schedule} maxLength={120} onChange={e=>update({schedule:e.target.value})}/></label>
      <label>Información comercial<textarea rows={3} maxLength={500} value={data.note} onChange={e=>update({note:e.target.value})}/></label>
    </details>
    {data.phone!==row.data.phone&&!!data.phone&&!data.verified&&<small className="order-alert">Confirma el nuevo teléfono antes de guardar.</small>}
    {error&&<p role="alert" className="order-alert">{error}</p>}
    <button className="btn-primary" disabled={busy||!changed||!!invalid||!!primary||!!other}
      onClick={async()=>{
        wait(true)
        try{await book.submit({...row,data});close()}catch{fail("No se guardó. Revisa la sesión, el espacio o si hay un cambio pendiente.");wait(false)}
      }}>Guardar contacto</button>
  </dialog>
}

function contactSummary(data:ContactData){
  return [data.phone||"Sin número", data.verified?"Verificado":"Sin verificar",
    data.alternate&&"Alternativo "+data.alternate,
    data.whatsapp!=="none"&&"WhatsApp "+data[data.whatsapp],
    data.person,data.schedule,data.note].filter(Boolean).join(" · ")
}

function ContactButton({id}:{id:number}){
  const book=useContext(ContactContext)
  const [editing,open]=useState<SalesContact>()
  const row=book?.byId.get(id)
  if(!row||!book)return null
  const entry=book.queue.find(q=>q.row.id===id)
  const blocked=book.blocked.includes(id)
  return <>
    {blocked&&entry?<details><summary className="order-alert">Revisar cambio sin aplicar</summary>
      <p>En este equipo · {contactSummary(entry.row.data)}</p>
      <p>En ERP · {contactSummary(row.data)}</p>
      <button onClick={()=>{if(confirm("¿Descartar la copia local y conservar la versión de la ERP?"))void book.discard(id)}}>Descartar copia local</button>
    </details>:entry?<small className="order-alert">Guardado aquí · Falta sincronizar</small>:
    <button onClick={()=>open(row)}>{phoneStatus(row.data)==="Verificados"?"Editar contacto":row.data.phone?"Verificar teléfono":"Completar contacto"}</button>}
    {editing&&<EditContact row={editing} close={()=>open(undefined)}/>}
  </>
}

const cityLabel=(r:SalesContact)=>r.city?.trim().replace(/\s+/g," ")||"Sin ciudad"
const cityKey=(r:SalesContact)=>fold(cityLabel(r))
const searchable=(s:string)=>fold(s).replace(/[. +()-]/g,"")

export function Completion({client}:{client?:number}){
  const [city,selectCity]=useState("")
  const top=useRef<HTMLElement>(null)
  const book=useContext(ContactContext)
  const [mode,pick]=useState(client?"Todos":"Pendientes")
  const [limit,show]=useState(30)
  const [query,search]=useState(client?String(client):"")
  if(!book)return null
  const {items,queue,message}=book
  const filters:Record<string,(r:SalesContact)=>boolean>={
    "Pendientes":r=>phoneStatus(r.data)!=="Verificados",
    "Sin número":r=>phoneStatus(r.data)==="Sin número",
    "Por verificar":r=>phoneStatus(r.data)==="Por verificar",
    "Verificados":r=>phoneStatus(r.data)==="Verificados",
    "Todos":()=>true,
    "Sin sincronizar":r=>queue.some(q=>q.row.id===r.id)
  }
  const cities=new Map<string,string>()
  for(const row of items){
    const key=cityKey(row)
    if(!cities.has(key))cities.set(key,cityLabel(row))
  }
  const selected=cities.has(city)?city:""
  const state=mode==="Sin sincronizar"&&!queue.length?"Pendientes":mode
  const area=selected?items.filter(r=>cityKey(r)===selected):items
  const needle=searchable(query)
  const matches=client&&query===String(client)?area.filter(r=>r.id===client):needle?area.filter(r=>[r.name,r.registered_name,r.city,r.rut,r.data.phone&&"56"+r.data.phone,r.data.alternate&&"56"+r.data.alternate,r.id]
    .some(value=>searchable(String(value??"")).includes(needle))):area
  const list=matches.filter(filters[state])
  const verified=area.filter(filters.Verificados).length
  const outside=queue.filter(q=>!book.byId.has(q.row.id)&&book.blocked.includes(q.row.id))
  return <section ref={top} className="card completion">
    <div className="contact-progress">
      <div><b>{verified} de {area.length} {area.length===1?"teléfono verificado":"teléfonos verificados"}</b>
        <progress aria-label="Teléfonos verificados" max={area.length||1} value={verified}/></div>
      <button onClick={book.retry} aria-label="Actualizar contactos">↻</button>
    </div>
    {message&&<p role="alert">{message}</p>}
    {!items.length&&!message&&<p role="status">Sin contactos disponibles. Pulsa ↻ para actualizar la lista.</p>}
    {queue.length>0&&<small className="order-alert">{queue.length} {queue.length===1?"cambio local":"cambios locales"} sin sincronizar</small>}
    {outside.map(({row})=><div key={row.id}>Cliente {row.id} fuera de tu cartera. No se envió el cambio.
      <button onClick={()=>{if(confirm("¿Descartar el cambio local sin enviarlo?"))void book.discard(row.id)}}>Descartar cambio local</button>
    </div>)}
    {!!items.length&&<>
      <div className="contact-filters">
        <label><span aria-hidden="true">{cities.get(selected)||"Todas las ciudades"}</span>
        <select aria-label="Ciudad" value={selected} onChange={e=>{selectCity(e.target.value);show(30)}}>
          <option value="">Todas las ciudades</option>
          {[...cities].sort(([a],[b])=>a.localeCompare(b,"es")).map(([key,label])=>
            <option value={key} key={key}>{label}</option>)}
        </select></label>
        <label><span aria-hidden="true">{state} ({list.length})</span>
        <select aria-label="Estado de verificación" value={state} onChange={e=>{pick(e.target.value);show(30)}}>
          {Object.keys(filters).filter(k=>k!=="Sin sincronizar"||queue.length).map(k=>
            <option key={k} value={k}>{k} ({matches.filter(filters[k]).length})</option>)}
        </select></label>
        <input type="search" aria-label="Filtrar contactos" placeholder="Local, razón social o RUT" value={query} onChange={e=>{search(e.target.value);show(30)}}/>
      </div>
      <div className="contact-list">{list.slice(0,limit).map(r=><article key={r.id}>
          <div className="contact-summary"><b>{r.name}</b><ContactIdentity row={r}/>
            <p className="contact-number"><span>{validPhone(r.data.phone)?"+56 "+r.data.phone.replace(/^(\d)(\d{4})(\d{4})$/,"$1 $2 $3"):"Sin número válido"}</span>
              {validPhone(r.data.phone)&&<small>{r.data.verified?"✓ Verificado":"Por verificar"}</small>}</p>
          </div>
          <ContactButton id={r.id}/>
        </article>)}
        {!list.length&&<><p>{needle?"Sin coincidencias.":"Sin clientes en este filtro."}</p>
          <button onClick={()=>{search("");selectCity("");pick("Todos");show(30)}}>Mostrar toda la cartera</button></>}
      </div>
      {list.length>10&&<div className="sales-actions">
        {list.length>limit&&<button onClick={()=>show(limit+30)}>Ver más clientes</button>}
        <button onClick={()=>top.current?.scrollIntoView({block:"start"})}>↑ Volver a filtros</button>
      </div>}
    </>}
  </section>
}
