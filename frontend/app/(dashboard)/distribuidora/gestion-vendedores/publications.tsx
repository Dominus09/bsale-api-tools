"use client"
import {useEffect,useState} from "react"
import {Rules} from "./rules"
import {Button} from "@/components/ui/button"
import {Card,CardContent,CardHeader,CardTitle} from "@/components/ui/card"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders} from "@/lib/api"

import {loadPolicy,PolicyEditor,type Policy} from "./discount-policy"

type Action={preapproved?:boolean;variant:number;minimum:number;rate:number;label:string;box:number}
type Strategy={action?:Action|null;policy?:Policy|null;id?:number;title:string;description:string;flyer:string;starts_on:string;ends_on:string;seller_codes:string[];highlighted:boolean;status:"draft"|"published"|"suspended";revision:number}
type Product={stock:number|null;units_per_box:number|null;id:number;name?:string;description?:string;bar_code?:string}
type FocusItem=Product&{reason:string}
type Focus={week_start:string;revision:number;items:FocusItem[]}
const field="block w-full rounded-md border bg-background p-2"
async function request<T>(path:string,body?:unknown,method="PUT"):Promise<T>{
  const r=await fetch(getApiBaseUrl()+"/distribuidora/sales-management"+path,{cache:"no-store",headers:{...getAuthHeaders(),"Content-Type":"application/json"},...(body===undefined?{}:{method,body:JSON.stringify(body)})})
  const data=await r.json().catch(()=>null)
  if(!r.ok)throw Error(typeof data?.detail==="string"?data.detail:data?.detail?.[0]?.msg||"No se confirmó la operación. HTTP "+r.status)
  return data as T
}
function blank(day:string):Strategy{return {title:"",description:"",flyer:"",starts_on:day,ends_on:day,seller_codes:[],highlighted:false,status:"draft",revision:0}}
function monday(day:string){const d=new Date(day+"T12:00:00Z");d.setUTCDate(d.getUTCDate()-((d.getUTCDay()+6)%7));return d.toISOString().slice(0,10)}
async function compress(file:File){
  if(!["image/jpeg","image/png","image/webp"].includes(file.type)||file.size>20*1024*1024)throw Error("Elige JPG, PNG o WebP de hasta 20 MB.")
  const image=await createImageBitmap(file)
  try{
    const canvas=document.createElement("canvas")
    const scale=Math.min(1,1400/Math.max(image.width,image.height))
    canvas.width=Math.max(1,Math.round(image.width*scale));canvas.height=Math.max(1,Math.round(image.height*scale))
    const ctx=canvas.getContext("2d")
    if(!ctx)throw Error("No se pudo procesar el flyer.")
    ctx.drawImage(image,0,0,canvas.width,canvas.height)
    for(const quality of [.85,.72,.6,.45,.3]){
      const output=canvas.toDataURL("image/webp",quality)
      if(output.length<=590000&&output.startsWith("data:image/webp;base64,"))return output
    }
    throw Error("Flyer demasiado pesado. Reduce su tamaño.")
  }finally{image.close()}
}
const clean=(p:Policy):Policy=>({...p,volume_enabled:false,volume_label:"Sin acción",volume_min:1,volume_rate:1})
const format=(p:Product)=>[p.name||"Variante "+p.id,p.description].filter(Boolean).join(" · ")
const low=(p:Product)=>p.stock==null||p.stock<Math.max(1,p.units_per_box||1)
function Products({pick,disabled,selected=[]}:{pick:(p:Product)=>void;disabled:boolean;selected?:number[]}){
  const [q,query]=useState(""),[items,list]=useState<Product[]>([]),[message,tell]=useState("")
  useEffect(()=>{
    let active=true
    list([]);tell("")
    if(q.trim().length<2)return
    tell("Buscando…")
    const timer=setTimeout(()=>void request<{items:Product[]}>("/focus-products?q="+encodeURIComponent(q.trim())).then(r=>{
      if(active){list(r.items);tell(r.items.length?"":"Sin coincidencias. Prueba con el código de barras.")}
    }).catch(()=>{if(active)tell("No se pudo consultar el catálogo.")}),300)
    return ()=>{active=false;clearTimeout(timer)}
  },[q])
  return <div className="space-y-2">
    <input className={field} type="search" maxLength={80} placeholder="Busca marca, formato o código de barras" aria-label="Buscar producto" value={q} onChange={e=>query(e.target.value)}/>
    <small role="status">{message}</small>
    <div className="max-h-96 overflow-auto">{items.map(p=><div className="flex items-center gap-2 py-3 border-b" key={p.id}>
      <div className="flex-1"><b>{format(p)}</b><div className="text-xs text-muted-foreground">{p.bar_code} · {p.units_per_box? p.units_per_box+" un. por caja":"Sin formato de caja"}</div>
      <small className={low(p)?"text-amber-600":"text-emerald-600"}>{p.stock==null?"Stock sin actualizar":p.stock<=0?"Agotado":p.stock.toLocaleString("es-CL")+" un. en BC"+(low(p)?" · Stock bajo":"")}</small></div>
      <Button type="button" size="sm" variant="outline" disabled={disabled||selected.includes(p.id)||low(p)} onClick={()=>pick(p)}>{selected.includes(p.id)?"Elegido":"+ Agregar"}</Button>
    </div>)}</div>
  </div>
}
type Mode="Sin descuento y comodines"|"Tabla general"|"Acción por producto"|"Metas del equipo"|"Avisos y flyers"
export function StrategyEditor({day,sellers,plans}:{plans:React.ReactNode;day:string;sellers:{code:string;name:string}[]}){
  const [mode,choose]=useState<Mode>("Tabla general")
  const [editing,show]=useState(false)
  const [original,split]=useState<Strategy>()
  const [rows,setRows]=useState<Strategy[]>([])
  const [form,setForm]=useState<Strategy>(()=>blank(day))
  const [error,setError]=useState("")
  const [busy,setBusy]=useState(false)
  const [loaded,setLoaded]=useState(false)
  async function reload(){
    setBusy(true);setError("")
    try{setRows((await request<{items:Strategy[]}>("/strategies")).items);setLoaded(true)}
    catch(e){setError(String(e instanceof Error?e.message:e))}
    finally{setBusy(false)}
  }
  useEffect(()=>{void reload()},[])
  const patch=(p:Partial<Strategy>)=>setForm(f=>({...f,...p}))
  const action=form.action
  const legacy=form.policy?.volume_enabled
  const title=action?("Acción · "+action.label).slice(0,120):form.title
  const description=action?("Desde "+action.minimum+" cajas de "+action.label+" ("+action.box+" un. por caja), "+action.rate+"% en cajas completas. "+(action.rate>10?"Acción preautorizada por gerencia.":action.rate>8?"Requiere factura y autorización de gerencia.":"Sujeto a revisión de la OC.")+" Se aplica el mejor descuento sin sumar porcentajes."):form.description
  function edit(m:Mode,s?:Strategy){
    show(true);split(undefined)
    choose(m);setForm(s||blank(day));setError("")
  }
  async function save(){
    if(original&&action){
      if(!confirm("¿Separar la tabla y la acción en dos publicaciones con los mismos vendedores, fechas y estado?"))return
      setBusy(true);setError("")
      try{
        const result=await request<{table:Strategy;action:Strategy}>("/strategies/"+original.id+"/split",{
          revision:original.revision,title:form.title,description:form.description,
          action:{variant:action.variant,minimum:action.minimum,rate:action.rate,preapproved:action.rate>10&&!!action.preapproved}
        },"POST")
        setRows(old=>[result.table,result.action,...old.filter(x=>x.id!==original.id)])
        show(false);split(undefined);setError("Listo. La tabla y la acción ya se pueden editar por separado.")
      }catch(e){setError(e instanceof Error?e.message:"No se pudo separar.")}
      finally{setBusy(false)}
      return
    }
    if(legacy&&!confirm("La acción anterior dejará de aplicarse al guardar esta tabla. Revisa el título y las condiciones. Luego publica la acción por separado. ¿Continuar?"))return
    setBusy(true);setError("")
    try{
      const {id,flyer,starts_on,ends_on,seller_codes,highlighted,status,revision}=form
      const result=await request<Strategy>("/strategies"+(id?"/"+id:""),{title,description,flyer,starts_on,ends_on,seller_codes,highlighted,status,revision,policy:form.policy?clean(form.policy):null,action:action?{variant:action.variant,minimum:action.minimum,rate:action.rate,preapproved:action.rate>10&&!!action.preapproved}:null},id?"PUT":"POST")
      setRows(old=>[result,...old.filter(s=>s.id!==result.id)])
      setForm(result);show(false)
      setError("Estrategia guardada.")
    }catch(e){setError(e instanceof Error?e.message:"No se pudo guardar.")}
    finally{setBusy(false)}
  }
  const type=(s:Strategy)=>s.policy?"Tabla general":s.action?"Acción por producto":"Avisos y flyers"
  const visible=rows.filter(s=>type(s)===mode)
  const team=(s:Strategy)=>s.seller_codes.length?sellers.filter(v=>s.seller_codes.includes(v.code)).map(v=>v.name).join(", "):"Todo el equipo"
  const dayText=(date:string)=>date.split("-").reverse().join("/")
  return <div className="space-y-4 text-sm">
    {!editing&&<div className="grid grid-cols-2 gap-2 lg:grid-cols-5">{(["Tabla general","Acción por producto","Metas del equipo","Avisos y flyers","Sin descuento y comodines"] as Mode[]).map((m,i)=>
      <button key={m} disabled={busy} aria-pressed={mode===m} className={"rounded-xl border p-3 text-left "+(mode===m?"border-rose-600 bg-rose-500/5":"bg-card")} onClick={()=>{choose(m);setError("")}}><strong>{m}</strong><p className="text-xs text-muted-foreground">{["Descuento por cantidad","Un formato y una condición","Objetivos por vendedor","Comunicación al equipo","Bloqueos y excepciones"][i]}</p></button>)}</div>}
    {mode==="Sin descuento y comodines"?<Rules/>:mode==="Metas del equipo"?plans:<>
    {!editing?<><div className="flex gap-2 flex-wrap items-center">
      <h2 className="text-lg font-semibold mr-auto">{mode}</h2>
      <Button variant="outline" disabled={busy} onClick={()=>void reload()}>Actualizar</Button>
      <Button disabled={busy||!loaded} onClick={()=>edit(mode)}>{mode==="Tabla general"?"Importar tabla":mode==="Acción por producto"?"+ Crear acción":"+ Nuevo aviso"}</Button>
    </div>
    {mode==="Acción por producto"&&<p>Puedes publicar varias acciones para formatos distintos. Requiere tabla vigente con tope de 8%.</p>}
    {loaded&&!visible.length&&<p className="rounded-xl border p-6 text-muted-foreground">Todavía no hay publicaciones en esta sección.</p>}
    {visible.map(s=><article key={s.id} className="space-y-3 rounded-xl border bg-card p-5">
      <div className="flex items-center gap-3 flex-wrap"><h3 className="font-semibold text-base mr-auto">{s.title}</h3>
        <span className="rounded-md bg-muted px-2 py-1">{s.status==="published"?(s.ends_on<day?"Finalizada":s.starts_on>day?"Programada":"Vigente"):s.status==="draft"?"Borrador":"Suspendida"}</span>
      </div>
      <p className="text-muted-foreground">{team(s)} · {dayText(s.starts_on)} al {dayText(s.ends_on)}</p>
      {s.action?<p className="font-semibold">{s.action.rate}% desde {s.action.minimum} cajas de {s.action.box} un. {s.action.rate>10?" · Preautorizada":s.action.rate>8?" · Requiere gerencia":""}</p>:s.policy?
        <details><summary className="cursor-pointer">Ver descuentos · Hasta {s.policy.seller_cap}% por vendedor</summary>
        <div className="mt-3 grid grid-cols-2 gap-4 sm:grid-cols-3">{(["boxes","bottles","flour"] as const).map((k,i)=><div key={k}><b>{["Cajas","Licores y vinos","Harinas"][i]}</b>{s.policy?.[k].map((n,j)=><p className="border-b py-2" key={j}>Desde {n} {["cajas","un.","sacos"][i]} → <b>{j+1}%</b></p>)}</div>)}</div>
        </details>:<p>{s.description}</p>}
      {s.policy?.volume_enabled&&<div className="space-y-2 rounded-lg bg-amber-500/10 p-3">
        <b>Esta tabla también incluye una acción</b>
        <p>{s.policy.volume_label} · {s.policy.volume_rate}% desde {s.policy.volume_min} cajas</p>
        <Button disabled={busy} onClick={()=>{edit("Acción por producto",{...s,title:"Tabla general",description:"Descuentos por cantidad según los tramos publicados.",policy:null});split(s)}}>Separar acción de la tabla</Button>
      </div>}
      <div className="flex gap-2 flex-wrap"><Button variant="outline" disabled={busy} onClick={()=>edit(mode,s)}>{s.policy?.volume_enabled?"Editar solo la tabla":"Editar"}</Button>
      <Button variant="outline" disabled={busy} onClick={()=>edit(mode,{...s,id:undefined,revision:0,status:"draft",policy:s.policy?clean(s.policy):null})}>Duplicar como borrador</Button></div>
    </article>)}</>:<div className="flex flex-wrap gap-3 items-center"><Button variant="outline" disabled={busy} onClick={()=>{show(false);split(undefined);setError("")}}>← Volver</Button><h2 className="text-lg font-semibold">{original?"Separar acción de la tabla":mode}</h2></div>}
    {editing&&loaded&&<div className="grid gap-4 lg:grid-cols-[3fr_2fr]"><Card className="p-5 min-w-0"><form onSubmit={e=>{e.preventDefault();void save()}}><fieldset disabled={busy} className="grid gap-3 md:grid-cols-2 min-w-0">
      {original?.policy&&<div className="md:col-span-2 space-y-3">
        <b>1. Revisa la tabla que se conservará</b>
        <p>Se mantienen los tramos, fechas, vendedores y estado. Elige textos que describan solo los descuentos generales.</p>
        <details><summary className="cursor-pointer">Ver texto original</summary>{original.title} · {original.description}</details>
        <label className="block">Nombre de la tabla<input className={field} required maxLength={120} value={form.title} onChange={e=>patch({title:e.target.value})}/></label>
        <label className="block">Mensaje al vendedor<textarea className={field} required maxLength={3000} value={form.description} onChange={e=>patch({description:e.target.value})}/></label>
        {original.flyer&&<p>El flyer se conservará en la tabla general.</p>}
        <b className="block">2. Busca el formato exacto de la acción</b>
        <p>Antes · {original.policy.volume_label} · {original.policy.volume_rate}% desde {original.policy.volume_min} cajas</p>
        {original.policy.volume_rate>12&&<p className="text-amber-600">La tasa anterior supera el límite. Define una nueva tasa de hasta 12% o vuelve sin guardar.</p>}
      </div>}
      {mode==="Acción por producto"&&action&&action.rate>10&&<label className="md:col-span-2 p-3 rounded-xl bg-amber-500/10"><input required type="checkbox" checked={!!action.preapproved} onChange={e=>patch({action:{...action,preapproved:e.target.checked}})}/> Preautorizo el {action.rate}% solo para este formato desde {action.minimum} cajas completas.</label>}
      {mode==="Acción por producto"?<>
        <div className="md:col-span-2"><h2 className="font-semibold mb-2">¿Qué producto quieres impulsar?</h2>
        <Products disabled={busy} pick={p=>{
          if(!p.units_per_box){setError("Este formato no tiene unidades por caja.");return}
          setError("");patch({action:{variant:p.id,label:format(p),box:p.units_per_box,minimum:action?.minimum||original?.policy?.volume_min||1,rate:action?.rate||original?.policy?.volume_rate||1}})
        }}/>
        {action&&<strong>{action.label} · Caja de {action.box}</strong>}</div>
        {action&&<><label>Desde cuántas cajas<input className={field} type="number" min={1} max={99999} required value={action.minimum||""} onChange={e=>patch({action:{...action,preapproved:false,minimum:Number(e.target.value)}})}/></label>
        <label>Descuento (%)<input className={field} type="number" min={1} max={12} required value={action.rate||""} onChange={e=>patch({action:{...action,preapproved:false,rate:Number(e.target.value)}})}/></label></>}
      </>:<>
      {mode==="Tabla general"&&!form.id&&<label className="md:col-span-2 rounded-lg border border-dashed p-3">Importar tabla (.json) como borrador
        <input className={field} type="file" accept=".json,application/json" disabled={busy} onChange={async e=>{
          const file=e.target.files?.[0];e.target.value=""
          if(!file)return
          setBusy(true);setError("")
          try{const data=await loadPolicy(file);patch({...data,policy:clean(data.policy),status:"draft",highlighted:true});if(data.policy.volume_enabled)setError("Se omitió la acción incluida en el archivo. Revisa el texto y créala en Acción por producto.")}
          catch{setError("No se pudo abrir la matriz. Revisa el archivo JSON.")}
          finally{setBusy(false)}
        }}/>
      </label>}
      {legacy&&form.policy&&<div className="md:col-span-2 p-3 bg-amber-500/10 rounded-xl">La tabla incluye {form.policy.volume_label} al {form.policy.volume_rate}% desde {form.policy.volume_min} cajas. Al guardar se quitará esa acción. Revisa el texto y créala aparte.</div>}
      {form.policy&&<PolicyEditor policy={form.policy} change={policy=>patch({policy})}/>}
      <label className="md:col-span-2">Título<input className={field} required maxLength={120} value={form.title} onChange={e=>patch({title:e.target.value})}/></label>
      <label className="md:col-span-2">Descripción y condiciones<textarea className={field} required maxLength={3000} rows={4} value={form.description} onChange={e=>patch({description:e.target.value})}/></label>
      </>}
      {!original&&<>
      <label>Inicio<input className={field} type="date" required value={form.starts_on} onChange={e=>patch({starts_on:e.target.value})}/></label>
      <label>Término<input className={field} type="date" required min={form.starts_on} value={form.ends_on} onChange={e=>patch({ends_on:e.target.value})}/></label>
      <label className="md:col-span-2">Flyer<input className={field} type="file" accept="image/jpeg,image/png,image/webp" disabled={busy} onChange={async e=>{const f=e.target.files?.[0];if(!f)return;setBusy(true);try{patch({flyer:await compress(f)})}catch(err){setError(err instanceof Error?err.message:"Flyer inválido")}finally{setBusy(false)}}}/></label>
      {form.flyer&&<div className="md:col-span-2"><img src={form.flyer} alt="Vista previa del flyer" className="max-h-60 rounded-md object-contain"/><Button type="button" variant="outline" onClick={()=>patch({flyer:""})}>Quitar flyer</Button></div>}
      <fieldset className="md:col-span-2"><legend>Vendedores · ninguno seleccionado = todos</legend><div className="flex flex-wrap gap-3">{sellers.map(s=><label key={s.code} className="flex items-center gap-1"><input type="checkbox" checked={form.seller_codes.includes(s.code)} onChange={e=>patch({seller_codes:e.target.checked?[...form.seller_codes,s.code]:form.seller_codes.filter(c=>c!==s.code)})}/>{s.name}</label>)}</div></fieldset>
      <label>Estado<select className={field} value={form.status} onChange={e=>patch({status:e.target.value as Strategy["status"]})}><option value="draft">Borrador</option><option value="published">Publicada</option><option value="suspended">Suspendida</option></select></label>
      <label className="flex items-center gap-2"><input type="checkbox" checked={form.highlighted} onChange={e=>patch({highlighted:e.target.checked})}/>Destacada</label>
      </>}
      <Button className="md:col-span-2" type="submit" disabled={busy||(mode==="Tabla general"&&!form.policy)||(mode==="Acción por producto"&&!action)}>{original?"Confirmar separación":<>Guardar {form.status==="draft"?"borrador":form.status==="published"?"y publicar":"y suspender"}</>}</Button>
    </fieldset></form></Card>
    <Card className="p-5 self-start"><strong>{original?"Resultado de la separación":"Así lo verá el vendedor"}</strong>
      {original&&<div className="rounded-lg border p-4"><b>{form.title}</b><p>{form.description}</p><p>{original.policy?.boxes.length} tramos de cajas · Sin acción incluida</p></div>}<div className="rounded-xl bg-zinc-900 p-5 text-white space-y-3">
      <small>{form.seller_codes.length?sellers.filter(s=>form.seller_codes.includes(s.code)).map(s=>s.name).join(", "):"Todo el equipo"} · {form.starts_on} al {form.ends_on}</small>
      <h3 className="text-lg font-bold text-rose-200">{original&&!action?"Selecciona el producto":title||mode}</h3><p className="whitespace-pre-wrap">{original&&!action?"La acción quedará en una publicación aparte.":description||"Completa los datos para revisar el mensaje."}</p></div>
      {action&&<p className={action.rate>8?"text-amber-600":"text-emerald-600"}>{action.rate>10?"El 11% y 12% requieren preautorización expresa.":action.rate>8?"Gerencia debe aprobar cada pedido con factura.":"Dentro del límite del vendedor."}</p>}
    </Card></div>}
    </>}
    {error&&<p role="status" className="rounded-lg bg-muted p-3">{error}</p>}
  </div>
}
export function FocusEditor({day}:{day:string}){
  const [week,setWeek]=useState(()=>monday(day))
  const [focus,setFocus]=useState<Focus|null>(null)
  const [preview,view]=useState(false)
  const [error,setError]=useState("")
  const [busy,setBusy]=useState(false)
  useEffect(()=>{
    let active=true;view(false);setFocus(null);setError("");setBusy(true)
    void request<Focus>("/focus?week="+week).then(v=>{if(active)setFocus(v)}).catch(e=>{if(active)setError(e.message)}).finally(()=>{if(active)setBusy(false)})
    return ()=>{active=false}
  },[week])
  async function save(){if(!focus)return;setBusy(true);setError("");try{setFocus(await request<Focus>("/focus",{week_start:focus.week_start,revision:focus.revision,items:focus.items.map(({id,reason})=>({id,reason}))}));setError("Foco publicado.")}catch(e){setError(e instanceof Error?e.message:"No se confirmó")}finally{setBusy(false)}}
  const next=new Date(monday(day)+"T12:00Z")
  next.setUTCDate(next.getUTCDate()+7)
  const reasons=["Prioridad comercial","Producto de temporada","Baja rotación","Mejorar cobertura","Lanzamiento"]
  return <div className="space-y-4 text-sm">
    <div className="flex flex-wrap gap-2 items-center"><h2 className="font-semibold mr-auto">Foco semanal</h2>
      <Button disabled={busy} variant="outline" onClick={()=>setWeek(monday(day))}>Esta semana</Button>
      <Button disabled={busy} variant="outline" onClick={()=>setWeek(next.toISOString().slice(0,10))}>Próxima semana</Button>
      <input aria-label="Semana desde el lunes" className="border rounded-lg p-2 bg-background" type="date" disabled={busy} value={week} onChange={e=>{if(e.target.value)setWeek(monday(e.target.value))}}/></div>
    {focus&&<div className="grid gap-4 md:grid-cols-2"><Card className="p-5 self-start"><b>¿Qué quieres que ofrezcan?</b>
      <Products disabled={busy||preview||focus.items.length>=30} selected={focus.items.map(p=>p.id)} pick={p=>setFocus({...focus,items:[...focus.items,{...p,reason:reasons[0]}]})}/>
    </Card><Card className="p-5"><h3 className="font-semibold">{preview?"Vista previa · ":""}{focus.items.length} productos en foco · Todo el equipo</h3>
      {focus.items.map(p=>{
        const change=(reason:string)=>setFocus({...focus,items:focus.items.map(x=>x.id===p.id?{...x,reason}:x)})
        return <article key={p.id} className="space-y-2 border-t pt-3"><div className="flex items-center gap-2"><strong className="flex-1">{format(p)}</strong>{!preview&&<Button variant="outline" disabled={busy} onClick={()=>setFocus({...focus,items:focus.items.filter(x=>x.id!==p.id)})}>Quitar</Button>}</div>
        {low(p)&&<small className="text-amber-600">Revisar stock en BC</small>}
        {preview?<p>{p.reason}</p>:<><label>Motivo<select className={field} disabled={busy} value={reasons.includes(p.reason)?p.reason:""} onChange={e=>change(e.target.value)}>{reasons.map(r=><option key={r}>{r}</option>)}<option value="">Otro motivo</option></select></label>
        {!reasons.includes(p.reason)&&<input aria-label="Motivo personalizado" disabled={busy} className={field} maxLength={200} value={p.reason} onChange={e=>change(e.target.value)}/>}</>}
        </article>})}
      <Button disabled={busy||focus.items.some(p=>!p.reason.trim())} variant="outline" onClick={()=>view(!preview)}>{preview?"Volver a editar":"Vista previa para vendedores →"}</Button>
      {preview&&<Button disabled={busy} onClick={()=>{if(focus.items.length||confirm("¿Dejar la semana sin productos?"))void save()}}>Publicar foco semanal</Button>}
    </Card></div>}
    {error&&<p role="status">{error}</p>}
  </div>
}
