"use client"

import {useEffect,useMemo,useState} from "react"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders,getStoredCompanyId} from "@/lib/api"
import {coverage,groups,issues,kinds,total,quantities,reportRows,precisionCounts,type Snapshot,type Row,type Kind} from "./model"

const num=(n:number)=>n.toLocaleString("es-CL",{maximumFractionDigits:3})
const money=(n:number|null)=>n==null?"Sin dato":"$"+num(n)
const date=(d:string)=>d.split("-").reverse().join("/")
const monthName=(m:string)=>new Date(m+"-01T12:00Z").toLocaleDateString("es-CL",{month:"long",year:"numeric"})
const panel="rounded-xl border bg-card p-4 space-y-3 min-w-0"
const input="block bg-background rounded-md border px-3 py-2 min-h-10 text-sm max-w-full"
const button="rounded-md border px-3 py-2 hover:bg-muted text-sm disabled:opacity-50"
const muted="text-sm text-muted-foreground"
const warn="text-amber-700 dark:text-amber-300"
const ok="text-emerald-700 dark:text-emerald-300"


export default function SalesControl(){
  const [data,set]=useState<Snapshot>()
  const [error,fail]=useState("")
  const [revision,reload]=useState(0)
  const [busy,loading]=useState(true)
  useEffect(()=>{
    const ctrl=new AbortController()
    async function load(){
      loading(true)
      fail("")
      try{
        if(getStoredCompanyId()!==3) throw Error("Selecciona la empresa de Bodega Central para consultar estas ventas.")
        const res=await fetch(getApiBaseUrl()+"/analytics/sales-control",{cache:"no-store",headers:getAuthHeaders(),signal:ctrl.signal})
        if(!res.ok)throw Error(res.status===403?"Requiere acceso de gerencia a Bodega Central.":"No se pudo consultar la sincronización. Vuelve a intentar.")
        const result:Snapshot=await res.json()
        if(!ctrl.signal.aborted)set(result)
      }catch(e){
        if(!ctrl.signal.aborted){set(undefined);fail(e instanceof Error?e.message:"Error de conexión")}
      }finally{if(!ctrl.signal.aborted)loading(false)}
    }
    void load()
    return ()=>ctrl.abort()
  },[revision])
  return <main className="mx-auto w-full max-w-7xl space-y-4 p-4 md:p-6 text-sm tabular-nums">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <div><div className={muted}>Inteligencia comercial · Bodega Central</div>
      <h1 className="text-2xl font-bold tracking-tight">Control de ventas Bsale</h1></div>
      <button className={button} disabled={busy} onClick={()=>reload(n=>n+1)}>{busy?"Consultando…":"Actualizar"}</button>
    </div>
    {error&&<p role="alert">{error}</p>}
    {data&&<Report key={data.today} data={data}/>}
  </main>
}

function Compare({values,all}:{values:ReturnType<typeof total>,all:boolean}){
  const [fields,set]=useState(["","",""])
  return <details className={panel}>
    <summary className="cursor-pointer font-semibold">Comparar con los totales de Bsale</summary>
    <p className={muted}>Ingresa los totales del mismo período y tipo, en pesos sin decimales. La diferencia es ERP menos Bsale. Solo se comparan totales, sin verificar cada documento. Los datos se borran al cambiar el filtro.</p>
    <div className="grid gap-3 sm:grid-cols-3">
      {[values.docs,values.gross,values.net].map((n,i)=>{
        const diff=n==null||fields[i]===""?null:n-Number(fields[i])
        return <label key={i}>{[all?"N.º de ventas":"Documentos","Bruto","Neto"][i]}
          <input className={input+" w-full mt-1"} placeholder="Valor Bsale" inputMode="numeric" value={fields[i]} onChange={e=>{
            const value=e.target.value.replace(/[$.\s]/g,"")
            if((i===0?/^\d{0,15}$/:/^-?\d{0,15}$/).test(value))set(fields.map((s,index)=>index===i?value:s))
          }}/>
          {diff!=null&&Number.isFinite(diff)&&<b className={diff===0?ok:warn}>Diferencia {i===0?num(diff):money(diff)}</b>}
        </label>
      })}
    </div>
  </details>
}

function Report({data}:{data:Snapshot}){
  const [commercial,change]=useState(true)
  const {types,rows:source,legacy}=useMemo(()=>reportRows(data,commercial),[data,commercial])
  const audit=useMemo(()=>coverage({...data,rows:source}),[data,source])
  const [from,start]=useState(data.today.slice(0,8)+"01")
  const [to,end]=useState(data.today)
  const [kind,type]=useState("all")
  const [mode,view]=useState("month")
  const [limit,show]=useState(31)
  if(legacy)return <p role="alert" className={panel+" "+warn}>Falta actualizar la API de ventas. La respuesta aún no incluye la boleta manual (tipo 10). Actualiza el backend y vuelve a consultar para revisar el cierre.</p>
  const valid=from>=data.start&&to<=data.today&&from<=to
  const period=source.filter(r=>r.day>=from&&r.day<=to)
  const rows=period.filter(r=>kind==="all"||String(r.kind)===kind)
  const days=groups(rows)
  const bad=days.filter(d=>!d.ok&&d.key<data.today)
  const alerts=days.filter(d=>!d.ok||d.zero)
  const selected=mode==="month"?groups(rows,true):mode==="alerts"?alerts:days
  const values=total(rows,kind==="all")
  const sales=total(period.filter(r=>r.kind!==9))
  const units=quantities(rows,kind==="all")
  const precision=precisionCounts(rows)
  const linked=rows.reduce((n,r)=>n+r.linked,0)
  const voucherReview=rows.reduce((n,r)=>n+(r.kind===25?r.review:0),0)
  const manualReview=rows.reduce((n,r)=>n+(r.kind===10?r.review:0),0)
  const adjustments=rows.reduce((n,r)=>n+r.adjustments,0)
  const excluded=rows.reduce((n,r)=>n+r.stored-r.docs,0)-linked-voucherReview-manualReview
  function range(a:string,b:string,tab="month"){start(a);end(b);view(tab);show(31)}
  function review(){type("all");range(data.start,data.today,"alerts")}
  const drill=(key:string)=>range(days.filter(d=>d.key.startsWith(key)).at(-1)!.key,days.find(d=>d.key.startsWith(key))!.key,"day")
  function info(items:Row[]){
    return items.map(r=>{
      const notes=issues(r)
      if(r.zeros?.length)notes.push("Total $0 · "+r.zeros.map(n=>n==null?"sin folio":"N.º "+n).join(", "))
      return notes.length?<div className={warn} key={r.kind}>{kinds[r.kind]} · {notes.join(" · ")}</div>:null
    })
  }
  const checkTime=audit.latest?new Date(audit.latest).toLocaleString("es-CL",{timeZone:"America/Santiago",day:"2-digit",month:"2-digit",hour:"2-digit",minute:"2-digit"}):"Sin registro"
  return <>
    <section className={panel}>
      <div className="flex flex-wrap gap-3 items-center justify-between">
        <div><p className={muted}>Histórico desde {date(data.start)} · {commercial?"Comercial con vales":"Tributario sin vales"}</p>
          <h2 className="text-lg font-semibold">{audit.through?"Cierre continuo hasta "+date(audit.through):"Sin cierre continuo"}</h2></div>
        <button className={button} onClick={review}><span className={audit.gaps.length?warn:ok}>{audit.gaps.length} días incompletos</span> · {audit.zeros.length} días con montos $0 →</button>
      </div>
      <p className={muted}>{audit.closed.length-audit.gaps.length} de {audit.closed.length} días completos hasta ayer · Última revisión del cron {checkTime} (Chile) · Hoy {source.some(r=>r.day===data.today&&issues(r).length)?"pendiente de cierre":"provisorio"}</p>
      {!!data.untracked_types?.length&&<details>
        <summary className={"cursor-pointer "+warn}>Tipos de documento fuera de la sincronización ({data.untracked_types.length})</summary>
        <p className={muted}>Aparecen en el catálogo de Bsale. Revisa si corresponde incluirlos. Su presencia en el catálogo no confirma ventas en el período.</p>
        <ul className="list-disc pl-5">{data.untracked_types.map(t=><li key={t.id}>{t.name} · tipo {t.id}</li>)}</ul>
      </details>}
    </section>
    <section className={panel}>
      <div className="flex flex-wrap gap-3 items-end">
        <label>Vista<select className={input} value={commercial?"sales":"tax"} onChange={e=>{change(e.target.value==="sales");type("all");show(31)}}>
          <option value="sales">Comercial · incluye vales</option><option value="tax">Tributaria · sin vales</option>
        </select></label>
        <label>Desde<input type="date" className={input} min={data.start} max={data.today} value={from} onChange={e=>{start(e.target.value);show(31)}}/></label>
        <label>Hasta<input type="date" className={input} min={data.start} max={data.today} value={to} onChange={e=>{end(e.target.value);show(31)}}/></label>
        <label>Documento<select className={input} value={kind} onChange={e=>type(e.target.value)}><option value="all">Todos · restar NC</option>
          {types.map(k=><option key={k} value={k}>{kinds[k]}</option>)}</select></label>
        <button className={button} onClick={()=>range(data.today.slice(0,8)+"01",data.today,"day")}>Este mes</button>
        {Array.from(new Set(data.rows.map(r=>r.day.slice(0,4)))).map(y=><button className={button} key={y} onClick={()=>range(y+"-01-01",y===data.today.slice(0,4)?data.today:y+"-12-31")}>{y}</button>)}
        <button className={button} onClick={()=>range(data.start,data.today)}>Todo</button>
      </div>
      {!valid?<p role="alert">Elige fechas desde {date(data.start)} hasta hoy, en orden.</p>:<>
        <p className={bad.length||to===data.today?warn:ok}>{bad.length||to===data.today?"Cifras provisionales · "+bad.length+" días anteriores sin cierre"+(to===data.today?" · Incluye hoy":""):"Período completo"} · {days.filter(d=>d.ok&&!d.docs&&d.key<data.today).length} días cerrados sin documentos vigentes</p>
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          {[[kind==="all"?"N.º de ventas":"Documentos vigentes",num(kind==="all"?sales.docs:values.docs)],["Unidades",units==null?"Por confirmar":num(units)],["Total bruto",money(values.gross)],["Total neto",money(values.net)]].map(([title,value])=><div key={title} className="rounded-lg bg-muted/60 p-4">
            <p className={muted}>{title}</p><strong className="text-xl lg:text-2xl">{value}</strong>
          </div>)}
        </div>
        <p className={muted}>{commercial?num(precision.used)+" documentos con precisión del Excel de Bsale. El resto usa cabeceras. Los totales se redondean al peso y pueden diferir de Bsale.":"Incluye boletas manuales y excluye vales de venta. Bruto y neto según la cabecera de cada documento."}</p>
        {commercial&&precision.stale>0&&<p className={warn} role="status">Documentos modificados desde la exportación ({num(precision.stale)}). Se omitieron los importes del Excel y se usaron las cabeceras actualizadas.</p>}
        <p className={muted}>Por fecha de emisión, ambos días incluidos. {kind==="all"?"El número de ventas excluye las NC. Se descuenta su monto una sola vez.":"Montos del tipo seleccionado sin cambiar el signo."} {excluded} no vigentes excluidos.</p>
        <p className={muted}>{values.docs} documentos considerados · {adjustments} NC de precio o texto sin movimiento de unidades{commercial&&(" · "+linked+" vales vinculados excluidos · "+voucherReview+" vales por revisar")}</p>
        {manualReview>0&&<p className={warn}>Boletas manuales excluidas por folio repetido o ausente ({num(manualReview)}). Consulta los días en «Revisar».</p>}
      </>}
    </section>
    {valid&&<>
      <Compare key={from+to+kind+commercial} all={kind==="all"} values={{...values,docs:kind==="all"?sales.docs:values.docs}}/>
      {kind==="all"&&<section className={panel}>
        <h2 className="font-semibold">Desglose del período</h2>
        <div className="overflow-x-auto"><table className="w-full whitespace-nowrap text-right">
          <thead className={muted}><tr><th className="text-left py-2">Tipo</th><th>Documentos</th><th>Bruto</th><th>Neto</th></tr></thead>
          <tbody>{[...types.filter(k=>k!==9).map(k=>[kinds[k as Kind],total(period.filter(r=>r.kind===k))] as const),["Ventas antes de NC",sales] as const,["Notas de crédito (restar)",total(period.filter(r=>r.kind===9),false)] as const,["Después de NC",values] as const].map(([name,v])=>
            <tr key={name} className={"border-t "+(v===values?"font-bold":v===sales?"font-semibold":"")}><td className="py-2 pr-6 text-left">{name}</td><td>{num(v.docs)}</td><td className="pl-6">{money(v.gross)}</td><td className="pl-6">{money(v.net)}</td></tr>)}</tbody>
        </table></div>
      </section>}
      <section className={panel}>
        <div className="flex flex-wrap gap-2">{[["month","Por mes"],["day","Por día"],["alerts","Revisar ("+alerts.length+")"]].map(([k,title])=>
          <button key={k} aria-pressed={mode===k} className={button+(mode===k?" bg-primary text-primary-foreground hover:bg-primary/90":"")} onClick={()=>{view(k);show(31)}}>{title}</button>)}</div>
        {!selected.length?<p className={ok}>Sin incidencias en este filtro.</p>:<div className="overflow-x-auto"><table className="w-full text-right whitespace-nowrap">
          <thead className={muted}><tr><th className="text-left py-2">Emisión</th><th className="text-left">Estado</th><th>{kind==="all"?"Ventas":"Docs."}</th><th>Unidades</th><th>Bruto</th><th>Neto</th></tr></thead>
          <tbody>{selected.slice(0,limit).map(g=>{
            const v=kind==="9"?total(g.items,false):g
            const count=kind==="all"?g.items.reduce((n,r)=>n+(r.kind===9?0:r.docs),0):v.docs
            const qty=quantities(g.items,kind==="all")
            const provisional=g.items.some(r=>r.day===data.today)
            return <tr className="border-t" key={g.key}>
              <td className="text-left py-3 pr-4">{mode==="month"?<button className="underline underline-offset-4" onClick={()=>drill(g.key)}>{monthName(g.key)} ›</button>:date(g.key)}</td>
              <td className="text-left pr-4">
                <span className={!g.ok||g.zero||provisional?warn:ok}>{!g.ok?(g.key===data.today?"Hoy · sin cierre":"Incompleto"):provisional?"Provisorio":g.zero?"Revisar $0":!g.docs?"Sin movimiento":"Completo"}</span>
                {mode!=="month"&&info(g.items)}
              </td><td>{num(count)}</td><td className="pl-6">{qty==null?"Por confirmar":num(qty)}</td><td className="pl-6">{money(v.gross)}</td><td className="pl-6">{money(v.net)}</td>
            </tr>
          })}</tbody>
        </table></div>}
        {selected.length>limit&&<button className={button} onClick={()=>show(limit+31)}>Ver 31 días más</button>}
      </section>
    </>}
  </>
}
