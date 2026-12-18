"use client"
import {useEffect,useState} from "react"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders} from "@/lib/api"
import {date} from "./recovery-model"

type Seller={code:string;name:string}
type Target={id:number;name:string;seller:string;city:string|null}
type Event={at:string;channel:string;status:string;reason:string|null;note:string|null;follow_up:string|null}
type Task={id:number;client_id:number;name:string;seller:string;city:string|null;assigned_at:string;deadline:string;active:boolean;on_route:boolean;attempts:number;reached_at:string|null;latest:Event|null;sale:string|null;net:number|null;status:"open"|"expired"|"unassisted"|"recovered"|"review"}
const field="rounded-lg border bg-background px-3 py-2 text-sm disabled:opacity-50"
const call="rounded-lg bg-rose-700 text-white px-3 py-2 text-sm font-semibold disabled:opacity-50"
const amount=(n:number)=>"$"+n.toLocaleString("es-CL")
const when=(s:string)=>new Date(s).toLocaleString("es-CL",{timeZone:"America/Santiago",day:"2-digit",month:"2-digit",hour:"2-digit",minute:"2-digit"})
const endpoint=()=>getApiBaseUrl()+"/distribuidora/sales-management/recovery-tasks"
const labels={open:"En seguimiento",expired:"Venció sin compra",unassisted:"Compra sin contacto previo",recovered:"Recuperado",review:"Hora por confirmar"}

export function Assign({visible,active,name,finish,cancel}:{visible:Target[];active:Set<number>;name:(s:string)=>string;finish:()=>void;cancel:()=>void}){
  const [ids,pick]=useState<number[]>([]),[busy,wait]=useState(false),[error,fail]=useState("")
  const available=visible.filter(r=>!active.has(r.id))
  const selected=available.filter(r=>ids.includes(r.id))
  async function submit(){
    wait(true);fail("")
    try{
      const r=await fetch(endpoint(),{method:"POST",headers:getAuthHeaders(),body:JSON.stringify({items:selected.map(({id,seller})=>({id,seller}))})})
      if(!r.ok)throw Error(r.status===409?"Cambió el listado o ya existe una asignación. Actualiza y revisa la selección.":"No se pudo asignar. Revisa los permisos y la migración 081.")
      finish()
    }catch(e){fail(e instanceof Error?e.message:"Verifica el resultado antes de reintentar.");wait(false)}
  }
  return <fieldset disabled={busy} className="rounded-xl border p-4 space-y-3 text-sm">
    <div className="flex flex-wrap gap-2 items-center justify-between"><b>Asignar por 14 días al vendedor de cada local</b>
      <button className={field} onClick={()=>pick(selected.length===available.length?[]:available.map(r=>r.id))}>{selected.length===available.length?"Desmarcar":"Marcar disponibles de esta página"}</button>
    </div>
    <div className="grid md:grid-cols-2 gap-2">{visible.map(r=><label key={r.id} className="rounded-lg bg-muted/50 p-3 flex gap-3 items-center">
      <input type="checkbox" className="size-5 shrink-0" disabled={active.has(r.id)} checked={ids.includes(r.id)} onChange={e=>pick(e.target.checked?[...ids,r.id]:ids.filter(id=>id!==r.id))}/>
      <span><b>{r.name}</b> · {r.city}<br/>{name(r.seller)} · #{r.id} {active.has(r.id)&&"· Ya asignado"}</span>
    </label>)}</div>
    <p>La tarea aparecerá en Recuperar. No cambia el rutero ni envía WhatsApp.</p>
    {error&&<p role="alert">{error}</p>}
    <div className="flex gap-3"><button className={call} disabled={!selected.length} onClick={submit}>Confirmar asignación ({selected.length})</button>
      <button className={field} onClick={cancel}>Cancelar</button></div>
  </fieldset>
}

function Metrics({items,sellers}:{items:Task[];sellers:Seller[]}){
  const [seller,choose]=useState(""),[filter,select]=useState("all")
  const names=new Map(sellers.map(s=>[s.code,s.name]))
  const codes=Array.from(new Set(items.map(t=>t.seller)))
  const subset=items.filter(t=>!seller||t.seller===seller)
  const detail=subset.filter(t=>filter==="all"||filter===t.status||(filter==="pending"&&t.status==="open"&&!t.attempts)||
    (filter==="missed"&&t.attempts&&!t.reached_at)||(filter==="reached"&&t.reached_at))
  if(!items.length)return <p>No hay asignaciones en este período.</p>
  return <div className="space-y-4 text-sm">
    <div className="overflow-x-auto rounded-xl border"><table className="w-full whitespace-nowrap text-right tabular-nums">
      <thead className="bg-muted"><tr>{["Vendedor","Asignados","Con gestión","Contactados","Recuperados","Efectividad","Neto recuperado"].map((s,i)=><th key={s} className={"p-3 "+(!i?"text-left":"")}>{s}</th>)}</tr></thead>
      <tbody>{[...codes,""].map(code=>{
        const group=items.filter(t=>!code||t.seller===code)
        const recovered=group.filter(t=>t.status==="recovered")
        const net=recovered.reduce((sum,t)=>sum+Number(t.net),0)
        return <tr key={code} className={"border-t "+(code===seller?"bg-rose-500/10":"")}>
          <td className="p-3 text-left"><button className="underline font-semibold" onClick={()=>{choose(code);select("all")}}>{code?names.get(code)||code:"Todo el equipo"}</button></td>
          <td className="p-3">{group.length}</td><td className="p-3">{group.filter(t=>t.attempts).length}</td>
          <td className="p-3">{group.filter(t=>t.reached_at).length}</td><td className="p-3">{recovered.length}</td>
          <td className="p-3">{(100*recovered.length/group.length).toLocaleString("es-CL",{maximumFractionDigits:1})}%</td>
          <td className="p-3 font-semibold text-emerald-700 dark:text-emerald-300">{recovered.some(t=>t.net==null)?"Neto incompleto":amount(net)}</td>
        </tr>
      })}</tbody>
    </table></div>
    <details className="text-muted-foreground"><summary className="cursor-pointer">Cómo se mide la recuperación</summary>
      <p className="mt-2">Una asignación por local durante 14 días. Las gestiones incluyen intentos registrados en ruta, llamadas y Recuperar. Contactado significa que el vendedor declaró una visita o conversación realizada. La efectividad divide recuperados por asignados, incluidos los períodos abiertos.</p>
      <p>Se exige que la primera compra en BC sea posterior al contacto. Solo cuentan facturas y boletas vigentes sincronizadas. Se suma el primer día de regreso y se descuentan las notas de crédito de ese cliente desde ese día hasta el cierre del plazo, incluso si corresponden a otras compras. El resultado puede cambiar con la sincronización.</p>
    </details>
    <div className="flex flex-wrap gap-2 items-center justify-between">
      <b>{seller?names.get(seller)||seller:"Todo el equipo"} · {detail.length} de {subset.length}</b>
      <select className={field} value={filter} onChange={e=>select(e.target.value)} aria-label="Resultado de recuperación">
        <option value="all">Todos los resultados</option><option value="pending">Pendientes sin gestión</option>
        <option value="missed">Gestión sin contacto</option><option value="reached">Contactados</option>
        {Object.entries(labels).map(([k,v])=><option key={k} value={k}>{v}</option>)}
      </select>
    </div>
    {detail.map(t=><div key={t.id} className="border-t pt-3 grid gap-3 md:grid-cols-3 break-words">
      <div><b>{t.name}</b> · {t.city}<p>{names.get(t.seller)||t.seller}{!t.on_route&&" · Fuera de la ruta actual"}</p>
        <small>Asignado {when(t.assigned_at)} · Hasta {when(t.deadline)}</small></div>
      <div>{t.latest?<><b>{t.attempts} {t.attempts===1?"gestión":"gestiones"} · {t.reached_at?"Contacto "+when(t.reached_at):"Sin contacto"}</b>
        <p>Última · {t.latest.channel==="terreno"?"Visita":t.latest.channel==="whatsapp"?"WhatsApp":"Llamada"} · {when(t.latest.at)} · {t.latest.status==="done"?"Realizada":"Sin contacto"}</p>
        <p>{t.latest.reason||"Sin motivo registrado"} {t.latest.note}</p>
        {t.latest.follow_up&&<p>Volver a contactar el {date(t.latest.follow_up)}</p>}</>:"Sin gestión registrada"}</div>
      <div><b>{labels[t.status]}</b>{t.sale&&<p>Compra · {date(t.sale)}</p>}{t.net!=null&&<strong>{amount(Number(t.net))} neto</strong>}</div>
    </div>)}
  </div>
}

export function Tracking({sellers,days,period,refresh,report,error}:{sellers:Seller[];days:number;period:(n:number)=>void;refresh:()=>void;report?:Task[];error:boolean}){
  return <section className="space-y-4">
    <div className="flex flex-wrap justify-between items-center gap-2"><h2 className="font-semibold">Efectividad de recuperación · BC</h2>
      <select className={field} aria-label="Fecha de asignación" value={days} onChange={e=>period(Number(e.target.value))}>
        {[14,30,90].map(n=><option key={n} value={n}>Asignados en los últimos {n} días</option>)}</select>
      <button className={field} onClick={refresh}>Actualizar seguimiento</button></div>
    {error?<p role="alert">Seguimiento no disponible. Revisa la migración 081.</p>:report?<Metrics items={report} sellers={sellers}/>:<p>Consultando gestiones…</p>}
  </section>
}

export function useTracking(){
  const [report,set]=useState<Task[]>(),[error,fail]=useState(false),[rev,bump]=useState(0),[days,period]=useState(30)
  useEffect(()=>{
    const ctrl=new AbortController()
    set(undefined);fail(false)
    fetch(endpoint()+"?days="+days,{signal:ctrl.signal,headers:getAuthHeaders(),cache:"no-store"})
      .then(r=>{if(!r.ok)throw Error();return r.json()})
      .then(r=>{if(!ctrl.signal.aborted)set(r.items)})
      .catch(()=>{if(!ctrl.signal.aborted)fail(true)})
    return ()=>ctrl.abort()
  },[days,rev])
  return {report,error,days,period,refresh:()=>bump(n=>n+1)}
}
