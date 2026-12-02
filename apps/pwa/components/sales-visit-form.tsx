"use client"
import {useRef,useState} from "react"
import {registerSalesVisit,type SalesAgendaClient,type SalesGps,type SalesResult,type SalesToday,type SalesVisitInput} from "@/lib/api"
import {haversineMeters} from "@/lib/geo"

export const salesResultLabels:Record<SalesResult,string>={order_declared:"Pedido declarado",no_order:"Sin pedido",unavailable:"No disponible"}
const inputStyle={width:"100%",minHeight:44,border:"1px solid var(--border)",borderRadius:12,padding:10,background:"var(--surface-2)",color:"var(--text)"}
async function preparePhoto(file:File):Promise<string>{
  const url=URL.createObjectURL(file)
  try{
    const img=new Image()
    await new Promise<void>((resolve,reject)=>{img.onload=()=>resolve();img.onerror=()=>reject(new Error("No se pudo abrir la fotografía. Prueba en formato JPEG."));img.src=url})
    const scale=Math.min(1,1200/Math.max(img.naturalWidth,img.naturalHeight))
    const canvas=document.createElement("canvas")
    canvas.width=Math.max(1,Math.round(img.naturalWidth*scale));canvas.height=Math.max(1,Math.round(img.naturalHeight*scale))
    const ctx=canvas.getContext("2d")
    if(!ctx)throw new Error("No se pudo preparar la fotografía.")
    ctx.fillStyle="#fff";ctx.fillRect(0,0,canvas.width,canvas.height);ctx.drawImage(img,0,0,canvas.width,canvas.height)
    const data=canvas.toDataURL("image/jpeg",.76)
    if(!data.startsWith("data:image/jpeg;base64,")||data.length>1398104)throw new Error("La fotografía supera el límite de 1 MB.")
    return data.split(",")[1]
  }finally{URL.revokeObjectURL(url)}
}
export function SalesVisitForm({client,journeyId,date,online,onSaved,onCancel}:{client:SalesAgendaClient;journeyId:number;date:string;online:boolean;onSaved:(state:SalesToday)=>void;onCancel:()=>void}){
  const field=client.attention_type==="terreno"
  const [result,setResult]=useState<SalesResult|null>(null)
  const [reason,setReason]=useState("")
  const [notes,setNotes]=useState("")
  const [locationNote,setLocationNote]=useState("")
  const [gps,setGps]=useState<SalesGps|null>(null)
  const [locating,setLocating]=useState(false)
  const [photo,setPhoto]=useState<string|null>(null)
  const [processing,setProcessing]=useState(false)
  const [error,setError]=useState("")
  const [busy,setBusy]=useState(false)
  const action=useRef(false)
  const retry=useRef<{fingerprint:string;id:string}|null>(null)
  const distance=gps&&client.latitude!=null&&client.longitude!=null?haversineMeters(gps.latitude,gps.longitude,client.latitude,client.longitude):null
  const needsReview=field&&(!gps||distance==null||distance>250||gps.accuracy_m>100)
  function captureGps(){
    setGps(null);setError("")
    if(!navigator.geolocation){setError("GPS no disponible. Indica el motivo de revisión.");return}
    setLocating(true)
    navigator.geolocation.getCurrentPosition(p=>{
      setGps({latitude:p.coords.latitude,longitude:p.coords.longitude,accuracy_m:p.coords.accuracy});setLocating(false)
    },()=>{setLocating(false);setError("No se pudo obtener GPS. Puedes justificar la revisión.")},{enableHighAccuracy:true,maximumAge:0,timeout:12000})
  }
  async function save(){
    if(action.current||!online||!result||processing||locating)return
    if(result!=="order_declared"&&!reason.trim()){setError("Indica el motivo.");return}
    if(field&&(!photo||(needsReview&&!locationNote.trim()))){setError("Completa la fotografía y, si corresponde, el motivo de revisión.");return}
    const payload={expected_date:date,result,reason:result==="order_declared"?null:(reason.trim()||null),observations:notes.trim()||null,gps:field?gps:null,location_note:needsReview?(locationNote.trim()||null):null,photo_base64:field?photo:null}
    const fingerprint=JSON.stringify(payload)
    if(retry.current?.fingerprint!==fingerprint)retry.current={fingerprint,id:crypto.randomUUID()}
    const body:SalesVisitInput={...payload,request_id:retry.current!.id}
    if(!window.confirm("¿Confirmar esta gestión? El resultado quedará registrado y no podrá sobrescribirse."))return
    action.current=true;setBusy(true);setError("")
    try{onSaved(await registerSalesVisit(journeyId,client.client_bsale_id,body))}
    catch(e){setError((e instanceof Error?e.message:"No se confirmó la gestión.")+" Los datos siguen en el formulario. Puedes reintentar sin duplicar.")}
    finally{action.current=false;setBusy(false)}
  }
  return <section className="card" style={{display:"grid",gap:12}}>
    <p className="module-picker-kicker">Gestión · {field?"Terreno":"Teléfono"}</p>
    <h2>{client.display_name}</h2>
    <p className="muted">{[client.address,client.city].filter(Boolean).join(" · ")}</p>
    {!online?<div className="banner banner-error">Sin conexión. No cierres esta pantalla; todavía no existe guardado offline.</div>:null}
    {error?<div role="alert" className="banner banner-error">{error}</div>:null}
    <strong>Resultado comercial</strong>
    {Object.entries(salesResultLabels).map(([key,label])=><button type="button" key={key} aria-pressed={result===key} disabled={busy} className={result===key?"btn btn-primary":"btn"} onClick={()=>setResult(key as SalesResult)}>{label}</button>)}
    <p className="muted">Un pedido declarado no equivale a una venta confirmada en Bsale.</p>
    {result&&result!=="order_declared"?<label>Motivo obligatorio<textarea style={inputStyle} rows={2} maxLength={500} value={reason} disabled={busy} onChange={e=>setReason(e.target.value)}/></label>:null}
    <label>Observaciones comerciales<textarea style={inputStyle} rows={3} maxLength={1000} value={notes} disabled={busy} onChange={e=>setNotes(e.target.value)}/></label>
    {field?<><strong>Validación de ubicación</strong>
      <button type="button" className="btn" disabled={busy||locating} onClick={captureGps}>{locating?"Obteniendo GPS…":gps?"Actualizar ubicación":"Capturar ubicación"}</button>
      <p className="muted">{distance!=null?`Distancia aproximada: ${Math.round(distance)} m · precisión ${Math.round(gps?.accuracy_m||0)} m`:gps?"Cliente sin coordenadas verificables.":"Sin GPS capturado."}</p>
      <p style={{color:needsReview?"var(--text)":"var(--ok)"}}>{needsReview?"Requiere revisión de gerencia":"Ubicación dentro del radio · pendiente confirmación servidor"}</p>
      {needsReview?<label>Motivo de revisión obligatorio<textarea style={inputStyle} rows={2} maxLength={500} value={locationNote} disabled={busy} onChange={e=>setLocationNote(e.target.value)}/></label>:null}
      <strong>Fotografía obligatoria</strong>
      <input aria-label="Fotografía de evidencia" type="file" accept="image/*" capture="environment" disabled={busy||processing} onChange={async e=>{const file=e.target.files?.[0];if(!file)return;setProcessing(true);setError("");try{setPhoto(await preparePhoto(file))}catch(err){setError(err instanceof Error?err.message:"No se pudo procesar la fotografía.")}finally{setProcessing(false)}}}/>
      {photo?<img alt="Evidencia seleccionada" src={"data:image/jpeg;base64,"+photo} style={{maxWidth:"100%",maxHeight:180,objectFit:"contain",borderRadius:8}}/>:null}
      {processing?<p className="muted">Preparando fotografía…</p>:null}
    </>:null}
    <button type="button" className="btn btn-primary" disabled={busy||!online||!result||processing||locating||(field&&!photo)} onClick={()=>void save()}>{busy?"Confirmando…":"Registrar gestión"}</button>
    <button type="button" className="btn btn-ghost" disabled={busy||processing||locating} onClick={()=>{if(window.confirm("¿Salir del formulario? Los datos no confirmados se perderán."))onCancel()}}>Volver a agenda</button>
  </section>
}
