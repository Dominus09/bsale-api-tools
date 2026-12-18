"use client"
import {useEffect,useRef,useState} from "react"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders} from "@/lib/api"
import {Detail} from "./portfolio"
import {bands,filters,matches,date,label,select,priority,type Recovery,type Case} from "./recovery-model"

const field="rounded-lg border bg-background px-3 py-2 text-sm min-w-0"
type Seller={code:string;name:string}

function FollowUp({row,name}:{row:Case;name:string}){
  const [status,set]=useState("")
  const question=row.contact?.status==="done"&&row.contact.reason?
    "¿Qué acordaron y cuándo retomamos el contacto?":"¿Lo pudiste atender? ¿Por qué no está comprando y cuándo lo volvemos a contactar?"
  const text="Hola "+name.split(" ")[0]+", revisemos a "+row.name+(row.city?" de "+row.city:"")+
    (row.rut?" (RUT "+row.rut+")":"")+". "+(row.ordered?"Tiene una OC hoy. ¿Me confirmas cómo quedó el pedido?":
    (row.days==null?"No veo compras en BC. ":row.uncertain?"¿Me confirmas la última compra? ":"Lleva "+row.days+" días sin comprar en BC. ")+question)
  return <details className="mt-2">
    <summary className="cursor-pointer font-medium">Mensaje para {name.split(" ")[0]}</summary>
    <p className="my-2 select-text">{text}</p>
    <button className={field} onClick={async()=>{try{await navigator.clipboard.writeText(text);set("Copiado")}catch{set("Selecciona y copia el texto de arriba")}}}>Copiar para WhatsApp</button> <small role="status">{status}</small>
  </details>
}

export function RecoveryDialog({code,sellers,close,summary}:{code:string;sellers:Seller[];close:()=>void;summary:string}){
  const modal=useRef<HTMLDialogElement>(null)
  const [data,set]=useState<Recovery>(),[error,fail]=useState(false),[rev,reload]=useState(0)
  const [band,choose]=useState(bands[5]),[city,area]=useState(""),[state,filter]=useState(filters[0]),[q,search]=useState("")
  const [id,open]=useState<number>()
  useEffect(()=>{
    const node=modal.current!
    node.showModal()
    return ()=>node.close()
  },[])
  useEffect(()=>{
    const c=new AbortController()
    fail(false);set(undefined)
    fetch(getApiBaseUrl()+"/distribuidora/sales-management/recovery/"+encodeURIComponent(code),
      {headers:getAuthHeaders(),cache:"no-store",signal:c.signal})
      .then(r=>{if(!r.ok)throw Error();return r.json()})
      .then(v=>{if(!c.signal.aborted)set(v)}).catch(()=>{if(!c.signal.aborted)fail(true)})
    return ()=>c.abort()
  },[code,rev])
  const name=sellers.find(s=>s.code===code)?.name||code,day=data?.date??""
  const base=select(data?.items??[],q,city,state,day)
  const rows=base.filter(r=>matches(r,band)).sort((a,b)=>priority(b,day)-priority(a,day)||(b.days??0)-(a.days??0))
  return <dialog ref={modal} aria-labelledby="recovery-title" onCancel={close}
    className="m-auto max-h-[90dvh] w-[960px] max-w-[96vw] rounded-2xl bg-card text-card-foreground border p-0 backdrop:bg-black/60 text-sm">
    <header className="sticky top-0 bg-card border-b p-4 flex items-center justify-between gap-2">
      <div><h2 id="recovery-title" className="font-bold text-lg">{name} · Recuperar clientes</h2>
        <p className="text-muted-foreground">{summary}</p></div>
      <button className={field} onClick={close}>Cerrar</button>
    </header>
    <section className="p-4 space-y-4">
      {id?<><button className={field} onClick={()=>open(undefined)}>← Volver al seguimiento</button><Detail id={id} sellers={sellers}/></>:
        !data?error?<p role="alert">No se pudo cargar el seguimiento. <button className={field} onClick={()=>reload(n=>n+1)}>Reintentar</button></p>:<p>Consultando clientes…</p>:<>
        <div className="flex flex-wrap gap-2 items-center justify-between">
          <small>BC al {date(day)} · Últimas compras sincronizadas · Las OC de hoy se muestran aparte.</small>
          <button className={field} onClick={()=>reload(n=>n+1)}>Actualizar</button>
        </div>
        <div className="grid sm:grid-cols-2 lg:grid-cols-4 gap-2">
          <select className={field} value={band} aria-label="Días sin compra" onChange={e=>choose(e.target.value)}>
            {bands.map(b=><option key={b} value={b}>{b} ({base.filter(r=>matches(r,b)).length})</option>)}
          </select>
          <select className={field} aria-label="Gestión" value={state} onChange={e=>filter(e.target.value)}>{filters.map(s=><option key={s}>{s}</option>)}</select>
          <select className={field} aria-label="Comuna" value={city} onChange={e=>area(e.target.value)}><option value="">Todas las comunas</option>
            {Array.from(new Set(data.items.map(r=>r.city))).sort().map(c=>c&&<option key={c}>{c}</option>)}</select>
          <input className={field} type="search" placeholder="Nombre o RUT" value={q} onChange={e=>search(e.target.value)}/>
        </div>
        <p className="font-semibold">{band} · {rows.length} clientes</p>
        {band==="Por confirmar"&&<p>Faltan cierres. Confirma la última venta antes de contactar.</p>}
        {band==="Sin historial"&&<p>Sin compras en los datos disponibles. Se excluyen de perdidos.</p>}
        {!rows.length&&<p>Sin clientes en este filtro. Prueba con «Por recuperar» para revisar desde 4 días.</p>}
        {rows.map(r=><article key={r.id} className="border-t pt-3 grid sm:grid-cols-[2fr_1fr_2fr] gap-3 break-words">
          <div><button className="font-bold underline text-left" onClick={()=>open(r.id)}>{r.name}</button>
            <p className="text-muted-foreground">{r.city} · {r.rut||"Sin RUT"}</p>
            <FollowUp row={r} name={name}/></div>
          <div><b>{r.days==null?"Sin historial":r.days+" días"}</b>
            {r.last&&<p>{date(r.last)}</p>}
            {r.net!=null&&<small>${Number(r.net).toLocaleString("es-CL")} neto</small>}
            {r.cadence&&<p className="text-muted-foreground">Cada {r.cadence} días</p>}</div>
          <div><b>{label(r.contact)}</b>
            <p>{r.contact?.status==="done"?r.contact.reason||"Motivo sin registrar":(r.contact?.reason?r.contact.reason+" · ":"")+"Motivo sin confirmar"}</p>
            {r.contact?.note&&<p className="text-muted-foreground">{r.contact.note}</p>}
            {r.contact?.follow_up&&<p className="font-semibold">Volver a contactar el {date(r.contact.follow_up)}</p>}</div>
        </article>)}
      </>}
    </section>
  </dialog>
}
