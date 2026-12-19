"use client"
import {useContext,useEffect,useRef,useState} from "react"
import type {SalesContact,ContactData} from "@/lib/api"
import {validPhone,pastedPhone} from "@/lib/contact-phone"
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

type Point=[number,number]
function Picker({point,select}:{point:Point|null;select:(p:Point)=>void}){
  const box=useRef<HTMLDivElement>(null)
  const [error,fail]=useState(false)
  const initial=useRef(point)
  useEffect(()=>{
    let active=true,dispose=()=>{}
    void import("maplibre-gl").then(m=>{
      if(!box.current||!active)return
      const pos=initial.current
      const map=new m.Map({container:box.current,style:{version:8,sources:{base:{type:"raster",
        tiles:["https://tile.openstreetmap.org/{z}/{x}/{y}.png"],tileSize:256,maxzoom:19,
        attribution:'© <a href="https://www.openstreetmap.org/copyright">OpenStreetMap contributors</a>'}},
        layers:[{id:"base",type:"raster",source:"base"}]},center:pos?[pos[1],pos[0]]:[-73.7,-42.7],zoom:pos?16:7})
      if(pos)new m.Marker().setLngLat([pos[1],pos[0]]).addTo(map)
      dispose=()=>map.remove()
      map.addControl(new m.NavigationControl())
      map.on("click",e=>select([e.lngLat.lat,e.lngLat.lng]))
      map.on("error",()=>{if(active)fail(true)})
    }).catch(()=>fail(true))
    return ()=>{active=false;dispose()}
  },[select])
  return <><div ref={box} style={{height:260}}/>{error&&<small>Mapa no disponible. Usa el GPS.</small>}</>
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
  const [map,toggle]=useState(false)
  const [error,fail]=useState("")
  const [busy,wait]=useState(false)
  const dialog=useRef<HTMLDialogElement>(null)
  const update=(v:Partial<ContactData>)=>set(old=>({...old,...v}))
  const choose=useRef(([lat,lon]:Point)=>{
    if(!(lat>=-56&&lat<=-17&&lon>=-76&&lon<=-66)){fail("Ubicación fuera de cobertura.");return}
    update({geo_verified:false,lat:+lat.toFixed(6),lon:+lon.toFixed(6)})
    toggle(false);fail("")
  }).current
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
    <label>Quién hace los pedidos<input value={data.person} maxLength={100} onChange={e=>update({person:e.target.value})}/></label>
    <label>Mejor día y horario<input placeholder="Martes antes de las 11" value={data.schedule} maxLength={120} onChange={e=>update({schedule:e.target.value})}/></label>
    <label>Información comercial<textarea rows={3} maxLength={500} value={data.note} onChange={e=>update({note:e.target.value})}/></label>
    <strong>Ubicación del local</strong>
    <small className="contact-point">{data.lat==null?"Sin ubicación":[data.lat,data.lon].map((v,i)=>
      <span key={i}>{i?"Longitud":"Latitud"} <b>{v?.toFixed(6)}</b></span>)}</small>
    <div className="sales-actions">
      <button disabled={busy} onClick={()=>{
        if(!navigator.geolocation){fail("GPS no disponible.");return}
        wait(true)
        navigator.geolocation.getCurrentPosition(p=>{wait(false);choose([p.coords.latitude,p.coords.longitude])},
          ()=>{wait(false);fail("No se pudo obtener la ubicación. Revisa los permisos o usa el mapa.")},
          {enableHighAccuracy:true,timeout:12000,maximumAge:0})
      }}>Usar mi ubicación</button>
      <button onClick={()=>toggle(!map)}>{map?"Cerrar mapa":"Elegir en mapa"}</button>
    </div>
    {map&&<><small>Acerca el mapa y toca el local para elegir el punto.</small>
      <Picker point={data.lat==null?null:[data.lat,data.lon!]} select={choose}/></>}
    <label className="verify"><input type="checkbox" disabled={data.lat==null||busy} checked={!!data.geo_verified}
      onChange={e=>update({geo_verified:e.target.checked})}/>Confirmé que el punto corresponde al local</label>
    {data.phone!==row.data.phone&&!!data.phone&&!data.verified&&<small className="order-alert">Confirma el nuevo teléfono antes de guardar.</small>}
    {error&&<p role="alert" className="order-alert">{error}</p>}
    <button className="btn-primary" disabled={busy||!changed||!!invalid||!!primary||!!other}
      onClick={async()=>{
        wait(true)
        try{await book.submit({...row,data});close()}catch{fail("No se guardó. Revisa la sesión, el espacio o si hay un cambio pendiente.");wait(false)}
      }}>Guardar contacto</button>
  </dialog>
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
      <p>En este equipo · {Object.values(entry.row.data).join(" · ")}</p>
      <p>En ERP · {Object.values(row.data).join(" · ")}</p>
      <button onClick={()=>{if(confirm("¿Descartar la copia local y conservar la versión de la ERP?"))void book.discard(id)}}>Descartar copia local</button>
    </details>:entry?<small className="order-alert">Guardado aquí · Falta sincronizar</small>:
    <button onClick={()=>open(row)}>{row.data.verified?(row.data.geo_verified?"Editar contacto":"Verificar ubicación"):row.data.phone?"Verificar teléfono":"Completar contacto"}</button>}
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
    "Pendientes":r=>!r.data.verified||!r.data.geo_verified,
    "Sin número":r=>!r.data.phone,
    "Sin ubicación":r=>r.data.lat==null,
    "Revisar ubicación":r=>r.data.lat!=null&&!r.data.geo_verified,
    "Revisar número":r=>!!r.data.phone&&!r.data.verified,
    "Completos":r=>r.data.verified&&!!r.data.geo_verified,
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
  const verified=area.filter(filters.Completos).length
  const outside=queue.filter(q=>!book.byId.has(q.row.id)&&book.blocked.includes(q.row.id))
  return <section ref={top} className="card completion">
    <div className="contact-progress">
      <div><b>{verified} de {area.length} {area.length===1?"cliente completo":"clientes completos"}</b>
        <progress aria-label="Clientes completos" max={area.length||1} value={verified}/></div>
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
            <p className="contact-number"><span>{r.data.phone?"+56 "+r.data.phone.replace(/^(\d)(\d{4})(\d{4})$/,"$1 $2 $3"):"Sin número válido"}</span>
              {r.data.phone&&<small>{r.data.verified?"✓ Confirmado":"Por confirmar"}</small>}</p>
            <small>{r.data.geo_verified?"✓ Ubicación confirmada":r.data.lat==null?"Sin ubicación":"Ubicación por confirmar"}</small>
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
