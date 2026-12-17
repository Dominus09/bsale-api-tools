"use client"
import {useEffect,useState} from "react"
import {getAuthHeaders} from "@/lib/api"
import {getApiBaseUrl} from "@/lib/api-base"

type Rule={id:number;revision:number;name:string;description:string;code:string;barcode:string;category:string;
  master_id:number|null;sec:number|null;source_sec:number|null;master_sec:number|null;text_sec:number|null;conflict:boolean;
  mode:string;restriction:string|null;reason:string|null;until_day:string|null;joker_from:string|null;joker_to:string|null;
  special_min:number|null;special_rate:number|null}
type Data={date:string;items:Rule[];added:number}
const labels:Record<string,string>={boxes:"01 · Caja",packs:"01 · Maleta",sacks:"01 · Saco",flour:"02 · Harina por saco",bottles:"03 · Unidad",pending:"Por clasificar",
  total:"0% · Exclusión total",volume:"0% · Suma volumen",off:"Desactivar",on:"Activar comodín"}
const normalize=(v:string)=>v.normalize("NFD").replace(/[\u0300-\u036f]/g,"").toLowerCase()
function suggestion(r:Rule){
  const text=normalize([r.name,r.description].join(" "))
  if(/oferta|combo|remate|promo/.test(text))return ""
  if(/harinilla|afrechillo/.test(text))return "sacks"
  if(/\bharina\b/.test(text))return "flour"
  if(/\b(pack|maleta)\b/.test(text))return "packs"
  if(/\blata\b/.test(text)||/cerveza|bebida|abarrote/.test(normalize(r.category||"")))return "boxes"
  if(/licor|whisk|vodka|tequila|gin|vino/.test(normalize(r.category||"")))return "bottles"
  return ""
}
const input="rounded-lg border bg-background px-3 py-2 text-sm max-w-full"
const button=input+" hover:bg-muted disabled:opacity-50"
const primary="rounded-lg px-4 py-2 text-sm bg-rose-700 text-white disabled:opacity-50"
export function Rules({master=false}:{master?:boolean}){
  const [data,set]=useState<Data>(),[busy,lock]=useState(true),[msg,tell]=useState("")
  const [query,search]=useState(""),[category,filter]=useState(""),[view,show]=useState(master?"all":"restricted")
  const [ids,choose]=useState<number[]>([]),[page,go]=useState(0)
  const [field,edit]=useState(master?"mode":"restriction"),[value,pick]=useState("")
  const [reason,describe]=useState(""),[start,from]=useState(""),[end,to]=useState("")
  async function load(payload?:object,sync=false){
    lock(true);tell("")
    try{
      const r=await fetch(getApiBaseUrl()+"/distribuidora/sales-management/rules"+(sync?"/sync":""),{
        method:sync?"POST":payload?"PUT":"GET",headers:{...getAuthHeaders(),"Content-Type":"application/json"},
        cache:"no-store",body:payload?JSON.stringify(payload):undefined})
      const body=await r.json()
      if(!r.ok)throw Error(typeof body.detail==="string"?body.detail:body.detail?.[0]?.msg||"No se pudo guardar.")
      set(body);choose([]);go(0);pick("");describe("");from("");to("")
      tell(sync?body.added+" productos agregados al maestro. Actualiza Logística para verlos.":payload?"Cambios guardados. Actualiza el catálogo en la PWA.":"")
    }catch(e){tell(e instanceof Error?e.message:"Error al consultar el maestro.")}
    finally{lock(false)}
  }
  useEffect(()=>{void load()},[])
  const list=data?.items||[],day=data?.date||""
  const restricted=(r:Rule)=>!!r.restriction&&(!r.until_day||r.until_day>=day)
  const views:Record<string,[(r:Rule)=>boolean,string]>={
    all:[()=>true,"Todas"],pending:[r=>r.mode==="pending","Por clasificar"],
    conflict:[r=>r.conflict,"SEC en conflicto"],missing:[r=>!r.sec&&!r.conflict,"Sin SEC"],
    absent:[r=>!r.master_id,"Sin maestro"],restricted:[restricted,"Sin descuento"],
    joker:[r=>!!r.joker_to&&r.joker_to>=day,"Comodines"],special:[r=>!!r.special_rate,"Preautorizadas fijas"]}
  const match=list.filter(r=>(!category||category===r.category)&&(!query||normalize([r.name,r.description,r.barcode,r.code,r.id].join(" ")).includes(normalize(query.trim()))))
  const rows=match.filter(views[view][0])
  const visible=rows.slice(page*50,page*50+50)
  const reset=()=>{choose([]);go(0)}
  const options=field==="mode"?["boxes","sacks","packs","flour","bottles","pending"]:field==="restriction"?["total","volume","off"]:["on","off"]
  async function save(key=field,val=value,selected=ids){
    const targets=list.filter(x=>selected.includes(x.id)).map(({id,revision})=>({id,revision}))
    const label=key==="sec"?"Confirmar SEC "+val:key==="stop_special"?"Desactivar la acción fija":labels[val]
    if(!targets.length||!confirm(label+" para "+targets.length+" variante(s). ¿Guardar?"))return
    await load({targets,field:key,value:val,reason:key==="restriction"?reason:"",
      start:key==="joker"&&val==="on"?start:null,end:["joker","restriction"].includes(key)&&val!=="off"?end||null:null})
  }
  return <section className="space-y-3 text-sm rounded-xl bg-card border p-4">
    <div className="flex flex-wrap gap-2 items-center"><h2 className="text-lg font-semibold mr-auto">{master?"Clasificación comercial · BC":"Restricciones y comodines"}</h2>
      {master&&<button disabled={busy} className={button} onClick={()=>{if(confirm("¿Agregar al maestro los códigos únicos faltantes sin reemplazar los existentes?"))void load(undefined,true)}}>Incorporar faltantes</button>}
      <button className={button} disabled={busy} onClick={()=>void load()}>Actualizar</button></div>
    <p className="text-muted-foreground">{master?"Cada formato se confirma por separado. Las sugerencias no activan descuentos.":"Se conserva el grupo original. La exclusión se aplica antes de cualquier promoción. Al terminar el bloqueo vuelve la regla vigente."}</p>
    {msg&&<p role="status" className="p-2 bg-muted rounded-lg">{msg}</p>}
    {busy&&<p>Consultando…</p>}
    {data&&<>
    <div className="flex flex-wrap gap-2"><input type="search" className={input+" flex-auto"} placeholder="Nombre, formato, SKU o código de barras" value={query} onChange={e=>{search(e.target.value);reset();show("all")}}/>
      <select className={input} value={category} aria-label="Categoría" onChange={e=>{filter(e.target.value);reset()}}><option value="">Todas las categorías</option>{Array.from(new Set(list.map(r=>r.category).filter(Boolean))).sort().map(c=><option key={c}>{c}</option>)}</select></div>
    <div className="flex flex-wrap gap-2">{Object.entries(views).map(([k,[test,label]])=><button key={k} className={view===k?primary:button} onClick={()=>{show(k);reset()}}>{label} · {match.filter(test).length}</button>)}</div>
    <fieldset disabled={busy} className="rounded-xl bg-muted/40 p-3 space-y-2">
      <div className="flex flex-wrap items-center gap-2"><b>{ids.length} seleccionadas</b>
        <button className={button} onClick={()=>choose(visible.map(r=>r.id))}>Marcar página</button>
        <button className={button} onClick={()=>choose([])}>Limpiar</button>
        {!master&&<select aria-label="Regla" className={input} value={field} onChange={e=>{edit(e.target.value);pick("");to("")}}><option value="restriction">Sin descuento</option><option value="joker">Comodín</option></select>}
        <select aria-label="Aplicar cambio" className={input} value={value} onChange={e=>pick(e.target.value)}><option value="">Elige una opción</option>{options.map(k=><option key={k} value={k}>{labels[k]}</option>)}</select>
        {field==="restriction"&&value&&value!=="off"&&<input maxLength={180} className={input} placeholder="Motivo del bloqueo" value={reason} onChange={e=>describe(e.target.value)}/>}
        {field==="joker"&&value==="on"&&<label>Desde <input className={input} type="date" value={start} onChange={e=>from(e.target.value)}/></label>}
        {!master&&value&&value!=="off"&&<label>Hasta {field==="restriction"?"(opcional)":""} <input className={input} type="date" min={day} value={end} onChange={e=>to(e.target.value)}/></label>}
        <button className={primary} disabled={!ids.length||!value||(field==="restriction"&&value!=="off"&&!reason.trim())||(field==="joker"&&value==="on"&&(!start||!end))} onClick={()=>void save()}>Guardar</button>
      </div>
      {value==="volume"&&<p>El producto queda a precio de lista y cuenta para el tramo de su grupo.</p>}
      {value==="total"&&<p>Precio de lista. No suma volumen ni activa el comodín.</p>}
    </fieldset>
    <div className="divide-y max-h-[58vh] overflow-auto">{visible.map(r=><article key={r.id} className="py-3 grid gap-2 md:grid-cols-[2fr_1fr_1fr] items-center">
      <label className="flex gap-3 items-center cursor-pointer"><input className="size-5 shrink-0" type="checkbox" checked={ids.includes(r.id)} onChange={e=>choose(e.target.checked?[...ids,r.id]:ids.filter(id=>id!==r.id))}/>
        <span><b>{[r.name,r.description].filter(Boolean).join(" · ")}</b><small className="block text-muted-foreground">{r.category} · #{r.id} · {r.barcode||r.code||"Sin código"}</small></span></label>
      <div><b>{labels[r.mode]}</b>{r.mode==="pending"&&suggestion(r)&&<div className="text-muted-foreground">Sugerido · {labels[suggestion(r)]}</div>}
        {restricted(r)&&<p className="text-amber-600">{labels[r.restriction!]} · {r.reason} · {r.until_day||"Hasta desactivar"}</p>}
        {r.joker_to&&r.joker_to>=day&&<p>Comodín · {r.joker_from} al {r.joker_to}</p>}
        {r.special_rate&&<p>{r.special_rate}% desde {r.special_min} cajas {restricted(r)?"· Bloqueada":""}{!master&&<button className="block underline" disabled={busy} onClick={()=>void save("stop_special","off",[r.id])}>Desactivar acción fija</button>}</p>}
      </div>
      <div><b>{r.conflict?"Revisar SEC":r.sec?"SEC "+r.sec:"Sin SEC"}</b>
        {master&&<details><summary className="cursor-pointer text-muted-foreground">Revisar formato</summary>
          <p>Maestro {r.master_sec??"—"} · Bsale {r.source_sec??"—"} · Texto {r.text_sec??"—"}</p>
          <form onSubmit={e=>{e.preventDefault();void save("sec",String(new FormData(e.currentTarget).get("sec")),[r.id])}}>
            <input aria-label="Unidades por caja" name="sec" className={input+" w-24"} type="number" min="1" max="9999" required defaultValue={r.sec??undefined}/>
            <button className={button} disabled={busy}>Confirmar</button></form>
        </details>}
      </div>
    </article>)}</div>
    {!rows.length&&<p>No hay productos con este filtro.</p>}
    <div className="flex items-center gap-3"><span>{rows.length} variantes · Página {page+1}</span>
      <button className={button} disabled={!page} onClick={()=>{choose([]);go(page-1)}}>Anterior</button>
      <button className={button} disabled={(page+1)*50>=rows.length} onClick={()=>{choose([]);go(page+1)}}>Siguiente</button></div>
    </>}
  </section>
}
