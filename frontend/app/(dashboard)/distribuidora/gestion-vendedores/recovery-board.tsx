"use client"

import {useEffect,useRef,useState} from "react"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders} from "@/lib/api"
import {bands,date,matches} from "./recovery-model"
import {Assign,Tracking,useTracking} from "./recovery-tracking"
import css from "./recovery-board.module.css"

type Row={id:number;name:string;city:string|null;seller:string;days:number;last:string;visits:number;average_days:number|null;estimate:number|null}
type Snapshot={date:string;items:Row[]}
const money=(value:number|null)=>value==null?"—":"$"+Number(value).toLocaleString("es-CL")
const size=8
const field="rounded-lg border bg-background px-3 py-2 text-sm min-w-0 disabled:opacity-50"
const meet=(r:Row,b:string)=>matches({days:r.days,ordered:false,uncertain:false},b)

export function RecoveryBoard({sellers}:{sellers:{code:string;name:string}[]}){
  const [data,set]=useState<Snapshot>(),[error,fail]=useState(false),[version,retry]=useState(0)
  const [band,choose]=useState(bands[2]),[seller,assign]=useState(""),[city,area]=useState("")
  const [page,move]=useState(0),[sort,order]=useState("net"),[busy,wait]=useState(false)
  const [feedback,say]=useState("")
  const tracking=useTracking()
  const [metrics,show]=useState(false),[picking,start]=useState(false)
  const sheet=useRef<HTMLDivElement>(null)
  useEffect(()=>{
    const c=new AbortController()
    fetch(getApiBaseUrl()+"/distribuidora/sales-management/recovery-board",{signal:c.signal,headers:getAuthHeaders(),cache:"no-store"})
      .then(r=>{if(!r.ok)throw Error();return r.json()})
      .then(result=>{if(!c.signal.aborted)set(result)})
      .catch(()=>{if(!c.signal.aborted)fail(true)})
    return ()=>c.abort()
  },[version])
  const tabs=<div className="flex gap-2 flex-wrap">
    <button className={metrics?field:"rounded-lg bg-rose-700 text-white px-3 py-2 text-sm"} onClick={()=>show(false)}>Por recuperar</button>
    <button className={metrics?"rounded-lg bg-rose-700 text-white px-3 py-2 text-sm":field} onClick={()=>{tracking.refresh();show(true)}}>Seguimiento y efectividad</button>
  </div>
  if(metrics)return <section className="space-y-4">{tabs}<Tracking sellers={sellers} {...tracking}/></section>
  if(error)return <div>{tabs}<p role="alert">No se pudo cargar la lista. <button className={field} onClick={()=>{fail(false);retry(v=>v+1)}}>Reintentar</button></p></div>
  if(!data)return <p role="status">Consultando compras de Bodega Central…</p>

  const name=(code:string)=>sellers.find(s=>s.code===code)?.name||code
  const team=seller?name(seller):"Todo el equipo"
  const pool=data.items.filter(r=>!seller||r.seller===seller)
  const local=pool.filter(r=>!city||r.city===city)
  const rows=local.filter(r=>meet(r,band))
  if(sort==="days")rows.sort((a,b)=>b.days-a.days)
  if(sort==="seller")rows.sort((a,b)=>name(a.seller).localeCompare(name(b.seller),"es"))
  const pages=Math.max(1,Math.ceil(rows.length/size))
  const visible=rows.slice(page*size,(page+1)*size)
  const priced=rows.filter(r=>r.estimate!=null)
  const sum=priced.length?priced.reduce((n,r)=>n+Number(r.estimate),0):null
  const period=date(data.date)
  const message=(seller?team:"Equipo")+", revisen en la app Recuperar → "+band+(city?" → "+city:"")+
    ". Prioricen los locales de la imagen y registren si lograron contactarlos, el motivo y la próxima gestión."
  const change=(next=0)=>{say("");move(next)}
  async function download(){
    if(!sheet.current)return
    const target=sheet.current
    wait(true);say("")
    try{
      const {default:capture}=await import("html2canvas-pro")
      await document.fonts.ready
      const canvas=await capture(target,{scale:2,backgroundColor:"#151921",logging:false})
      const a=document.createElement("a")
      a.href=canvas.toDataURL("image/png")
      a.download="Por-recuperar-"+period.replaceAll("/","-")+"-"+(seller||"equipo")+"-"+bands.indexOf(band)+"-p"+(page+1)+".png"
      a.click()
    }catch{say("No se pudo descargar. Puedes tomar un pantallazo del recuadro.")}
    finally{wait(false)}
  }
  return <section className="space-y-3">
    {tabs}
    {tracking.error&&<p role="alert">No se pudieron consultar asignaciones. Verifica la migración 081.</p>}
    <fieldset disabled={busy||picking} className="grid grid-cols-2 lg:grid-cols-4 gap-2">
      <select className={field} aria-label="Vendedor" value={seller} onChange={e=>{assign(e.target.value);area("");change()}}>
        <option value="">Todos los vendedores</option>{sellers.map(s=><option key={s.code} value={s.code}>{s.name}</option>)}
      </select>
      <select className={field} aria-label="Días sin compra" value={band} onChange={e=>{choose(e.target.value);change()}}>
        {bands.slice(0,9).map(b=><option key={b} value={b}>{b} ({local.filter(r=>meet(r,b)).length})</option>)}
      </select>
      <select className={field} aria-label="Comuna" value={city} onChange={e=>{area(e.target.value);change()}}>
        <option value="">Todas las comunas</option>{Array.from(new Set(pool.map(r=>r.city))).sort().map(c=>c&&<option key={c}>{c}</option>)}
      </select>
      <select className={field} aria-label="Orden" value={sort} onChange={e=>{order(e.target.value);change()}}>
        <option value="net">Mayor neto estimado</option><option value="days">Más días sin compra</option><option value="seller">Por vendedor</option>
      </select>
    </fieldset>
    {!rows.length?<p className="py-6">Sin clientes en este filtro. Prueba con otro tramo de días.</p>:<>
      {picking?<Assign visible={visible} active={new Set(tracking.report?.filter(t=>t.active).map(t=>t.client_id))}
        name={name} finish={()=>{start(false);tracking.refresh();show(true)}} cancel={()=>start(false)}/>:
      <div className="flex items-center gap-2 flex-wrap text-sm">
        <button className={field} disabled={!tracking.report||busy} onClick={()=>start(true)}>Asignar recuperación</button>
        <button disabled={busy} className="rounded-lg bg-rose-700 text-white font-semibold px-4 py-2" onClick={download}>{busy?"Preparando…":"Descargar imagen"}</button>
        <button className={field} onClick={async()=>{try{await navigator.clipboard.writeText(message);say("Mensaje copiado")}catch{say(message)}}}>Copiar mensaje</button>
        <button className={field+" ml-auto"} disabled={busy||!page} onClick={()=>change(page-1)}>← Anterior</button>
        <span>{page+1} / {pages}</span>
        <button className={field} disabled={busy||page+1>=pages} onClick={()=>change(page+1)}>Siguiente →</button>
      </div>}
      {feedback&&<p role="status" className="text-sm">{feedback}</p>}
      <div className="overflow-x-auto">
        <div ref={sheet} className={css.sheet}>
          <div className={css.top}><span>LA QUILLOTANA　/　VENTAS EN RUTA</span><span>BC · {period}</span></div>
          <div className={css.heading}>
            <div><h2>Por recuperar</h2><div>{team}{city?" · "+city:""}</div></div>
            <div className={css.amount}>Neto potencial del filtro<b>{money(sum)}</b></div>
          </div>
          <div className={css.strip}><b>App → Recuperar → {band}</b><span>{rows.length} {rows.length===1?"cliente":"clientes"} · Pág. {page+1} de {pages}</span></div>
          <table><thead><tr><th>Cliente / Vendedor</th><th>Sin compra</th><th>Compra cada</th><th>Neto estimado</th></tr></thead>
            <tbody>{visible.map(r=><tr key={r.id}>
              <td><b>{r.name}</b><small>{name(r.seller)} · {r.city||"Sin comuna"}</small></td>
              <td><strong>{r.days} días</strong><small>{date(r.last)}</small></td>
              <td>{r.average_days==null?"—":Number(r.average_days).toLocaleString("es-CL")+" días"}</td>
              <td>{money(r.estimate)}</td>
            </tr>)}</tbody>
          </table>
          <footer>Promedios de 180 días · {priced.length} de {rows.length} con estimación · Sin OC activa hoy</footer>
        </div>
      </div>
    </>}
    <details className="text-sm text-muted-foreground"><summary className="cursor-pointer">Cómo se calculan los promedios</summary>
      <p className="my-2">Usamos boletas y facturas vigentes de BC. Sumamos las compras del mismo día y restamos las notas de crédito del período. Dividimos ese neto por los días con compra para estimar un próximo pedido por local. El total suma todas las páginas del filtro.</p>
      <p>La frecuencia es el promedio de días entre fechas de compra distintas. El guion indica que faltan datos o hay menos de dos fechas en 180 días. Excluimos clientes sin historial, con fechas por confirmar o con OC activa hoy.</p>
    </details>
  </section>
}
