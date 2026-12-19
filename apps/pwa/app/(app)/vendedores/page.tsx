"use client"

import { useEffect, useRef, useState } from "react"
import {Completion} from "@/components/sales-contacts"
import {ContactContext,useContactBook,contactWhatsapp} from "@/components/use-sales-contacts"
import {SalesMap} from "@/components/sales-map"
import {clp,OrderCard,RouteCard,useOrders,whatsapp} from "@/components/sales-dashboard"
import "./sales.css"
import {Orders} from "@/components/sales-draft"
import {Publications} from "@/components/sales-publications"
import {Catalog} from "@/components/sales-catalog"
import {FieldProvider,Preparation} from "@/components/sales-field-provider"
import {SalesIcon,sections,screenFromHash,type Screen} from "@/components/sales-navigation"
import {ApiError} from "@/lib/api"
import {routeProgress,decide,santiagoDay,type Visit} from "@/lib/sales-field"
import {enqueue,fieldLogin,pendingVisits,read,remove,save,sameLogin,type Login} from "@/lib/sales-storage"
import { getRouteSummary,type RouteSummary,getSalesToday, startSalesToday, markSalesAttention, type SalesToday, type SalesAgendaClient, type SalesAttentionStatus } from "@/lib/api"
import { SalesCallList } from "@/components/sales-calls"
import {useRecovery} from "@/components/use-recovery"
import {due} from "@/lib/sales-recovery"
import {RecoveryList} from "@/components/sales-recovery"
import { SalesClientTools, SalesProfile, useProfileNavigation } from "@/components/sales-client-tools"
import { setActiveModuleId } from "@/lib/modules"
import { buildAddressSearchUrl, buildGoogleMapsNavigation } from "@/lib/navigation"

function localTime(value: string) {
  return new Date(value).toLocaleTimeString("es-CL", {timeZone:"America/Santiago",hour:"2-digit",minute:"2-digit"})
}

export default function VendedoresPage() {
  const [data,setData] = useState<SalesToday | null>(null)
  const [loading,setLoading] = useState(true)
  const [busy,setBusy] = useState(false)
  const [error,setError] = useState("")
  const [revision,setRevision] = useState(0)
  const [search,setSearch] = useState("")
  const [online,setOnline] = useState(true)
  const starting = useRef(false)
  const [view,setView]=useState<Screen>("home")
  const profile=useProfileNavigation()
  const version=useRef(0)
  const [login,setLogin]=useState<Login|null>(null)
  const [queue,setQueue]=useState<Visit[]>([])
  const [copy,setCopy]=useState(false)
  const [storageError,warn]=useState(false)
  const sending=useRef(false)

  useEffect(()=>{
    let session:Login
    try{session=fieldLogin()}catch{setLoading(false);setError("Revisa la sesión y el almacenamiento del equipo.");return}
    let localDay=santiagoDay()
    setLogin(session)
    function sync(){
      if(!sameLogin(session)){location.reload();return}
      localDay=santiagoDay()
      setOnline(navigator.onLine)
      if(!starting.current&&!sending.current)setRevision(n=>n+1)
    }
    function jump(){go(screenFromHash())}
    function navigate(e:Event){go((e as CustomEvent<Screen>).detail)}
    sync();jump()
    window.addEventListener("hashchange",jump)
    window.addEventListener("sales:go",navigate)
    function account(e:StorageEvent){
      if(!e.key||["pwa_user_id","sales-login","pwa_token"].includes(e.key))sync()
    }
    window.addEventListener("storage",account)
    window.addEventListener("online",sync)
    window.addEventListener("offline",sync)
    const timer=setInterval(()=>{
      if(!document.hidden&&(santiagoDay()!==localDay||(retry.current&&navigator.onLine)))sync()
    },45000)
    return ()=>{
      window.removeEventListener("hashchange",jump)
      window.removeEventListener("sales:go",navigate)
      window.removeEventListener("storage",account)
      window.removeEventListener("online",sync)
      window.removeEventListener("offline",sync)
      clearInterval(timer)
    }
  },[])
  const retry=useRef(false)
  retry.current=copy||!!queue.length
  function adopt(session:Login,next:SalesToday){
    if(!sameLogin(session))return
    setData(next);setCopy(false)
    if(next.seller)setActiveModuleId("vendedores")
    void save(session,"agenda",next).catch(()=>warn(true))
  }
  useEffect(()=>{
    if(!login)return
    const session=login
    const ctrl=new AbortController()
    const id=++version.current
    const valid=()=>!ctrl.signal.aborted&&id===version.current&&sameLogin(session)
    async function load(){
      setLoading(true);setError("")
      let current:SalesToday|undefined
      try{
        if(online)current=await getSalesToday(ctrl.signal)
      }catch(e){
        if(!valid())return
        if(e instanceof ApiError&&e.status<500){
          setData(null);setQueue([]);setError(e.message)
          await save(session,"agenda",null).catch(()=>{})
          return
        }
      }
      if(!valid())return
      const live=!!current
      if(current)adopt(session,current)
      else{
        current=await read<SalesToday>(session,"agenda")
        if(!valid())return
        setCopy(true)
        if(!current||current.date!==santiagoDay()){
          setData(null);setError("Conéctate para preparar la ruta de hoy.");return
        }
        setData(current)
      }
      if(!current.seller){setQueue([]);return}
      const seller=current.seller.code
      const visits=await pendingVisits(session,seller)
      if(!valid())return
      setQueue(visits)
      if(!live||sending.current)return
      sending.current=true
      try{
        for(const v of visits){
          if(!valid())return
          const step=decide(v,current)
          // Confirm the original snapshot without replacing today's route.
          if(step==="review"&&v.date<current.date&&v.at&&v.seller===current.seller?.code){
            try{
              const original=await markSalesAttention(v.journey,v.client,v.date,v.status,null,{occurred_at:v.at})
              if(valid()&&decide(v,original)==="confirmed"){
                await remove(session,v)
                if(valid())setQueue(q=>q.filter(x=>x!==v))
              }
            }catch{if(valid())setError("Hay una visita anterior por revisar.")}
            continue
          }
          if(step==="review")continue
          if(step==="send"){
            try{
              current=await markSalesAttention(v.journey,v.client,v.date,v.status,null,{occurred_at:v.at})
              if(!valid())return
              adopt(session,current)
            }catch(e){
              if(valid())setError("Hay gestiones por confirmar. Actualiza con señal.")
              if(e instanceof ApiError&&e.status===409)continue
              break
            }
          }
          if(decide(v,current)==="confirmed"){
            await remove(session,v)
            if(valid())setQueue(q=>q.filter(x=>x!==v))
          }
        }
      }finally{sending.current=false}
    }
    void load().catch(()=>{if(valid())warn(true)}).finally(()=>{if(valid())setLoading(false)})
    return ()=>ctrl.abort()
  },[login,revision,online])
  async function start() {
    if(!login||copy||!data?.can_start||starting.current||!online) return
    if(!window.confirm("¿Iniciar tu jornada comercial con esta agenda? No utilices la aplicación anterior en paralelo."))return
    starting.current=true;setBusy(true);setError("")
    try{adopt(login,await startSalesToday(data.date));go("agenda")}
    catch(e){setData(null);setError(e instanceof Error?e.message:"Inicio no confirmado. Actualiza antes de reintentar.")}
    finally{starting.current=false;setBusy(false)}
  }

  async function mark(c:SalesAgendaClient,status:SalesAttentionStatus,details?:{reason:string;note:string}){
    if(!login||!data?.seller||!data.journey||starting.current||loading||sending.current||!sameLogin(login))return
    if(data.date!==santiagoDay()){setError("Cambió el día. Actualiza la ruta.");return}
    const id=c.client_bsale_id
    starting.current=true;setBusy(true);setError("")
    try{
      if(!c.attention&&!details){
        const visit={seller:data.seller.code,date:data.date,journey:data.journey.id,client:id,status,at:new Date().toISOString()}
        await enqueue(login,visit)
        setQueue(q=>[...q,visit])
        if(navigator.onLine)setRevision(n=>n+1)
      }else if(online&&!copy&&c.attention&&(details||status!==c.attention.status)){
        const next=await markSalesAttention(data.journey.id,id,data.date,status,c.attention.status,details)
        version.current++;adopt(login,next);setLoading(false)
      }
    }catch(e){setError((e instanceof Error?e.message:"No se confirmó el cambio.")+" Actualiza la agenda antes de reintentar.")}
    finally{starting.current=false;setBusy(false)}
  }
  const [summary,setSummary]=useState<RouteSummary|null>(null)
  useEffect(()=>{
    setSummary(null)
    if(!online||copy)setFilter(f=>f==="risk"||f==="ordered"||f==="pendingOrders"?"all":f)
    if(view!=="agenda"||!data?.seller||!online||copy)return
    const controller=new AbortController()
    void getRouteSummary(controller.signal).then(s=>{if(!controller.signal.aborted&&s.date===data.date&&s.coverage&&s.items)setSummary(s)}).catch(()=>{})
    return ()=>controller.abort()
  },[view,data?.seller?.code,data?.date,revision,online,copy])
  const [map,showMap]=useState(false)
  const orders=useOrders(online&&!copy?data?.seller?.code:undefined,data?.date)
  useEffect(()=>{
    if(orders.changed&&!busy&&data&&online){
      go("home");setSearch("");setFilter("all")
      setRevision(n=>n+1)
    }
  },[orders.changed,busy,data,online])
  const [filter,setFilter]=useState("all")
  const waiting=new Map(queue.filter(v=>v.seller===data?.seller?.code&&v.journey===data?.journey?.id&&v.date===data?.date).map(v=>[v.client,v]))
  const progress=data?routeProgress(data,waiting,online&&!copy?orders.row:undefined):null
  const buyers=progress?.orders?.buyers
  const q=search.trim().toLowerCase()
  const contacts=useContactBook(login,data?.seller?.code,data?.date,online&&!copy)
  const recovery=useRecovery(login,data?.seller?.code,data?.date,online&&!copy)
  const [verifyId,verify]=useState<number>()
  const handled=new Set((data?.items??[]).filter(c=>(waiting.get(c.client_bsale_id)??c.attention)?.status==="done").map(c=>c.client_bsale_id))
  const assigned=recovery.tasks.filter(t=>Date.parse(t.deadline)>Date.now()&&recovery.rows?.some(r=>r.id===t.client_id&&
    (!t.reached_at||!!r.contact?.follow_up)&&due(r,data!.date,Date.now(),handled.has(r.id)||!!buyers?.has(r.id))))
  const rows=(data?.items||[]).map(c=>{
    const info=contacts.byId.get(c.client_bsale_id)?.data
    return info?{...c,phone:info.phone?"+56"+info.phone:null,latitude:info.lat,longitude:info.lon}:c
  }).filter(c=>{
    const id=c.client_bsale_id
    const pending=progress?.status.get(id)==="pending"
    const matches=filter==="all"||(filter==="risk"?(summary?.items[id]?.days??0)>=30:
      filter==="ordered"?buyers?.has(id):filter==="pendingOrders"?pending&&buyers?.has(id):
      filter==="pending"?pending:!pending)
    return matches&&[c.display_name,c.address,c.city,String(id)].join(" ").toLowerCase().includes(q)
  })
  function review(){
    setFilter("pendingOrders");setSearch("");showMap(false);go("agenda")
  }
  function go(next:typeof view){
    if(next!=="contacts")verify(undefined)
    history.replaceState(history.state,"","#"+next);profile.reset();setView(next);window.scrollTo(0,0)
  }
  const onBack=()=>go("home")
  const tiles=sections.slice(1).filter(([id])=>id!=="negotiate"&&id!=="contacts"&&id!=="recover")
  return <ContactContext.Provider value={contacts}><FieldProvider buyers={buyers} login={login} day={data} online={online&&!copy}><div className="seller">
    {view!=="home"&&<div className="sales-context"><SalesIcon id={view}/>{sections.find(x=>x[0]===view)?.[1]}<button onClick={onBack}>← Inicio</button></div>}
    {(!online||copy)&&view!=="orders"&&view!=="negotiate"&&<div className="field-notice" role="status">Sin conexión · {data?.journey?"Puedes marcar tu ruta. Los cambios se enviarán al recuperar señal.":"Inicia la jornada con señal antes de salir."}</div>}
    {storageError&&<div className="field-notice">No se pudo preparar el almacenamiento. Verifica el espacio del equipo.</div>}
    {!!recovery.queue.length&&<div className="field-notice" role="status">
      Recuperar · {recovery.queue.length} por sincronizar
      {recovery.blocked.map(e=><p key={e.body.request_id}>Revisar con gerencia · Cliente {e.client} · {e.body.reason} · {e.body.expected_date}</p>)}
      {online&&<button className="btn" onClick={recovery.refresh}>Reintentar</button>}
    </div>}
    {data?.seller&&queue.length>0&&<details className="field-notice"><summary>{queue.length} gestiones pendientes de confirmación</summary>
      {queue.map(v=><div key={v.journey+"-"+v.client}>{v.date} · Cliente {v.client} · {v.status==="done"?"Realizada":"No realizada"} · {localTime(v.at)}
        {decide(v,data)==="review"&&<> · Requiere revisión
          <button disabled={loading} onClick={async()=>{
            if(login&&confirm("¿Descartar esta copia local tras revisar la gestión?")){
              try{await remove(login,v);setRevision(n=>n+1)}catch{warn(true)}
            }
          }}>Descartar copia</button></>}</div>)}
    </details>}
    {!data?.seller&&view!=="home"?<p>{loading?"Cargando…":error||"Sin agenda disponible."}</p>:
    view==="catalog"?<Catalog/>:view==="focus"||view==="offers"?<Publications focus={view==="focus"}/>:
    view==="orders"||view==="negotiate"?<Orders online={online&&!copy} details={buyers?orders.row?.details:undefined}/>:view==="calls"?<SalesCallList online={online&&!copy} onBack={onBack}/>:
    view==="contacts"?<Completion client={verifyId}/>:
    view==="recover"?<RecoveryList online={online&&!copy} book={recovery} handled={handled} verify={id=>{verify(id);go("contacts")}}/>:view==="clients"?<SalesClientTools buyers={buyers}/>:
    profile.id!=null?<SalesProfile id={profile.id} ordered={buyers?.has(profile.id)} onBack={profile.back}/>:<>
    <section className="day-heading">
      <div className="sales-line"><div>
        <small className="muted">{data?.date.split("-").reverse().join("/")}{data?.seller&&<> · {data.journey?"En ruta desde "+localTime(data.journey.started_at):"Sin iniciar"}</>}</small>
        <h2>{data?.seller?.name||"Mi jornada"}</h2></div>
        <button aria-label="Actualizar agenda y pedidos" disabled={!online||busy||loading} onClick={()=>{orders.refresh();setRevision(n=>n+1)}}>↻</button>
      </div>
      {error&&<div className="banner banner-error" role="alert">{error}</div>}
      {loading&&!data&&<p role="status" className="muted">Consultando tu agenda…</p>}
      {data&&!data.seller&&<p className="muted">Vincula esta cuenta con un vendedor desde Gestión vendedores PWA en el ERP.</p>}
      {data?.seller&&<>
        {data.legacy_activity&&<div className="banner banner-error">Ya hay actividad en la aplicación anterior para hoy. Consulta a gerencia antes de iniciar.</div>}
        {!data.journey&&<button type="button" className="btn btn-primary" disabled={copy||!data.can_start||busy||loading||!online} onClick={()=>void start()}>{busy?"Confirmando inicio…":"Iniciar jornada"}</button>}
        {!data.planned&&<p className="muted">No hay clientes programados para este día en el rutero.</p>}
      </>}
    </section>
    {data?.seller&&progress&&<>
      <div className={view==="home"?"sales-overview":""}>
        {view==="home"&&(online&&!copy?<OrderCard orders={orders} data={data} progress={progress}/>:<section className="oc-card"><p>Pedidos de hoy · BC</p><small>Las OC se consultarán al recuperar la señal.</small></section>)}
        <RouteCard planned={data.planned} progress={progress} review={review}/>
      </div>
      <Preparation/>
    </>}
    {data?.seller&&view==="home"&&<div className="sales-grid">
      <button className="verify-module" onClick={()=>go("recover")}><SalesIcon id="recover"/>
        <span>Recuperar{assigned.length?" · "+assigned.length+" de gerencia":""}
          <small>{assigned.length?"Por contactar":recovery.tasks.length?"Al día con gerencia · Ver clientes":recovery.data?"Clientes sin compra":"Pendiente de descarga"}</small>
        </span><span aria-hidden="true">›</span></button>
      <button className="verify-module" disabled={busy} onClick={()=>go("contacts")}>
        <SalesIcon id="contacts"/>
        <span>Verificar clientes
          <small>{contacts.items.length
            ? "Pendientes · Teléfono ("+contacts.items.filter(r=>!r.data.verified).length+") · Ubicación ("+contacts.items.filter(r=>!r.data.geo_verified).length+")"
            : "Completar teléfono y ubicación"}</small>
          {!!contacts.queue.length&&<small>Sin sincronizar · {contacts.queue.length}</small>}
        </span>
        <span aria-hidden="true">›</span>
      </button>
      {tiles.map(([key,title,help])=><button key={key} disabled={busy||(key==="calls"&&data.legacy_activity)} onClick={()=>go(key)}>
        <SalesIcon id={key}/><span>{title}<small>{help}</small></span>
      </button>)}
    </div>}
    {view==="agenda"&&data?.seller?<section className="card route-list">
      <div className="sales-actions">{[["all","Todos"],["pending","Pendientes"],["done","Gestionados"],["ordered","Con OC"],...(filter==="pendingOrders"?[["pendingOrders","Pendientes con OC"]]:[]),["risk","30+ días"]].map(([key,title])=><button key={key} disabled={((key==="ordered"||key==="pendingOrders")&&!buyers)||(key==="risk"&&!summary)} aria-pressed={filter===key} onClick={()=>setFilter(key)}>{title}</button>)}</div>
      {(filter==="ordered"||filter==="pendingOrders")&&!buyers&&<p>Órdenes sin confirmar.</p>}
      {summary&&summary.coverage.closed<summary.coverage.expected&&<small>Historial parcial hasta ayer. Verifica antes de contactar.</small>}
      <button onClick={()=>showMap(v=>!v)}>{map?"Ocultar mapa":"Ver mapa"}</button>
      {map&&<SalesMap rows={rows} select={profile.open}/>}
      <input aria-label="Buscar cliente" placeholder="Buscar cliente, ciudad o dirección" value={search} onChange={e=>setSearch(e.target.value)} style={{width:"100%",minHeight:44,border:"1px solid var(--border)",borderRadius:12,padding:10,background:"var(--surface-2)",color:"var(--text)"}} />
      <p className="muted">{rows.length} de {data.planned} clientes</p>
      {filter==="pendingOrders"&&buyers&&!rows.length&&!q&&<p>Sin atenciones pendientes con OC. <button onClick={()=>setFilter("all")}>Ver toda la ruta</button></p>}
      <div style={{display:"grid",gap:10}}>
      {rows.map(c=>{
        const nav=c.latitude!=null&&c.longitude!=null?buildGoogleMapsNavigation({latitude:c.latitude,longitude:c.longitude,city:c.city,clientName:c.display_name}).google_maps_url:buildAddressSearchUrl({address:c.address,city:c.city,clientName:c.display_name})
        const local=waiting.get(c.client_bsale_id)
        const last=summary?.items[c.client_bsale_id]
        const phone=(c.phone||"").replace(/[^+\d]/g,"")
        const wa=contactWhatsapp(contacts.byId.get(c.client_bsale_id),whatsapp(phone))
        return <article key={c.client_bsale_id} style={{border:"1px solid var(--border)",borderRadius:12,padding:12,background:"var(--surface-2)"}}>
          <div style={{display:"flex",justifyContent:"space-between",gap:8}}><strong>{c.position}. {c.display_name}</strong><span className="pill">{c.attention_type==="telefonico"?"Teléfono":"Terreno"}</span></div>
          <p className="muted" style={{margin:"6px 0"}}>{[c.address,c.city].filter(Boolean).join(" · ")||"Sin dirección"}</p>
          {last&&<small className="muted">Última venta registrada hace {last.days} días · {clp(last.net)} neto</small>}
          {c.observations?<p style={{fontSize:".88rem"}}>{c.observations}</p>:null}
          {data.journey&&data.attention_enabled?<div style={{display:"flex",gap:8,flexWrap:"wrap",marginBottom:8}}>
            <button aria-pressed={(c.attention??local)?.status==="done"} className={c.attention?.status==="done"?"btn btn-primary btn-compact":"btn btn-compact"} disabled={busy||loading||!!local||!!c.attention&&(!online||copy)} onClick={()=>void mark(c,"done")}>{c.attention_type==="terreno"?"Visitado":"Contactado"}</button>
            <button aria-pressed={(c.attention??local)?.status==="not_done"} className={c.attention?.status==="not_done"?"btn btn-primary btn-compact":"btn btn-compact"} disabled={busy||loading||!!local||!!c.attention&&(!online||copy)} onClick={()=>void mark(c,"not_done")}>{c.attention_type==="terreno"?"No visitado":"No contactado"}</button>
          </div>:null}
          {data.notes_enabled&&c.attention&&<details key={c.attention.recorded_at}><summary>{c.attention.reason||"Motivo y observación"}</summary>
          <form onSubmit={e=>{e.preventDefault();const f=new FormData(e.currentTarget);void mark(c,c.attention!.status,{reason:String(f.get("reason")||""),note:String(f.get("note")||"")})}}>
            <select name="reason" aria-label="Motivo" defaultValue={c.attention.reason||""}><option value="">Sin motivo</option>
            {["Local cerrado","Tiene stock","Precios altos","Compra a competencia","Solicita llamada","Sin dinero","Otro"].map(r=><option key={r}>{r}</option>)}</select>
            <textarea aria-label="Observación" name="note" maxLength={400} defaultValue={c.attention.note||""}/>
            <button disabled={busy||!online||copy||loading||!!local}>Guardar observación</button>
          </form></details>}
          {buyers?.has(c.client_bsale_id)&&<small className="sales-ok">{!c.attention&&!local?"Con pedido hoy · Falta registrar atención":"Con pedido hoy"}</small>}
          <small className="muted">{local?"Guardado aquí · Falta confirmar":c.attention?"Registrado a las "+localTime(c.attention.recorded_at):buyers?.has(c.client_bsale_id)?null:"Pendiente"}</small>
          <div className="sales-actions">
          <button className="btn btn-ghost btn-compact" disabled={busy} onClick={()=>profile.open(c.client_bsale_id)}>Ficha</button>
          {wa&&<a className="btn btn-ghost btn-compact" href={wa} target="_blank" rel="noreferrer">WhatsApp</a>}
            {nav&&c.attention_type==="terreno"?<a className="btn btn-ghost btn-compact" href={nav} target="_blank" rel="noopener noreferrer">{c.latitude==null?"Buscar dirección":"Cómo llegar"}</a>:null}
            {phone.length>=7?<a className="btn btn-ghost btn-compact" href={"tel:"+phone}>Llamar</a>:null}
          </div>
        </article>
      })}
      </div>
    </section>:null}

    </>}
  </div></FieldProvider></ContactContext.Provider>
}
