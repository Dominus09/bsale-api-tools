"use client"
import {useEffect,useState} from "react"
import {Button} from "@/components/ui/button"
import {Card,CardContent,CardHeader,CardTitle} from "@/components/ui/card"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders} from "@/lib/api"

import {loadPolicy,PolicyEditor,type Policy} from "./discount-policy"

type Strategy={policy?:Policy|null;id?:number;title:string;description:string;flyer:string;starts_on:string;ends_on:string;seller_codes:string[];highlighted:boolean;status:"draft"|"published"|"suspended";revision:number}
type Product={id:number;name?:string;description?:string;bar_code?:string}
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
export function StrategyEditor({day,sellers}:{day:string;sellers:{code:string;name:string}[]}){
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
  async function save(){
    setBusy(true);setError("")
    try{
      const {id,title,description,flyer,starts_on,ends_on,seller_codes,highlighted,status,revision}=form
      const result=await request<Strategy>("/strategies"+(id?"/"+id:""),{title,description,flyer,starts_on,ends_on,seller_codes,highlighted,status,revision,policy:form.policy??null},id?"PUT":"POST")
      setRows(old=>[result,...old.filter(s=>s.id!==result.id)])
      setForm(result)
      setError("Estrategia guardada.")
    }catch(e){setError(e instanceof Error?e.message:"No se pudo guardar.")}
    finally{setBusy(false)}
  }
  return <Card><CardHeader><CardTitle>Estrategias comerciales</CardTitle></CardHeader><CardContent className="space-y-4 text-sm">
    <p className="text-muted-foreground">Carga campañas, flyers y vigencias. Los vendedores reciben solo las publicaciones asignadas, incluso sin conexión tras descargar.</p>
    <div className="flex gap-2"><Button variant="outline" disabled={busy} onClick={()=>void reload()}>Actualizar</Button><Button variant="outline" disabled={busy} onClick={()=>setForm(blank(day))}>Nueva estrategia</Button></div>
    {loaded&&<form className="grid gap-3 md:grid-cols-2" onSubmit={e=>{e.preventDefault();void save()}}>
      {!form.id&&<label className="md:col-span-2 rounded-lg border border-dashed p-3">Importar matriz privada (.json) · Se carga como borrador
        <input className={field} type="file" accept=".json,application/json" disabled={busy} onChange={async e=>{
          const file=e.target.files?.[0];e.target.value=""
          if(!file)return
          setBusy(true);setError("")
          try{const data=await loadPolicy(file);patch({...data,status:"draft",highlighted:true})}
          catch{setError("No se pudo abrir la matriz. Revisa el archivo JSON.")}
          finally{setBusy(false)}
        }}/>
      </label>}
      {form.policy&&<PolicyEditor policy={form.policy} change={policy=>patch({policy})}/>}
      <label className="md:col-span-2">Título<input className={field} required maxLength={120} value={form.title} onChange={e=>patch({title:e.target.value})}/></label>
      <label className="md:col-span-2">Descripción y condiciones<textarea className={field} required maxLength={3000} rows={4} value={form.description} onChange={e=>patch({description:e.target.value})}/></label>
      <label>Inicio<input className={field} type="date" required value={form.starts_on} onChange={e=>patch({starts_on:e.target.value})}/></label>
      <label>Término<input className={field} type="date" required min={form.starts_on} value={form.ends_on} onChange={e=>patch({ends_on:e.target.value})}/></label>
      <label className="md:col-span-2">Flyer<input className={field} type="file" accept="image/jpeg,image/png,image/webp" disabled={busy} onChange={async e=>{const f=e.target.files?.[0];if(!f)return;setBusy(true);try{patch({flyer:await compress(f)})}catch(err){setError(err instanceof Error?err.message:"Flyer inválido")}finally{setBusy(false)}}}/></label>
      {form.flyer&&<div className="md:col-span-2"><img src={form.flyer} alt="Vista previa del flyer" className="max-h-60 rounded-md object-contain"/><Button type="button" variant="outline" onClick={()=>patch({flyer:""})}>Quitar flyer</Button></div>}
      <fieldset className="md:col-span-2"><legend>Vendedores · ninguno seleccionado = todos</legend><div className="flex flex-wrap gap-3">{sellers.map(s=><label key={s.code} className="flex items-center gap-1"><input type="checkbox" checked={form.seller_codes.includes(s.code)} onChange={e=>patch({seller_codes:e.target.checked?[...form.seller_codes,s.code]:form.seller_codes.filter(c=>c!==s.code)})}/>{s.name}</label>)}</div></fieldset>
      <label>Estado<select className={field} value={form.status} onChange={e=>patch({status:e.target.value as Strategy["status"]})}><option value="draft">Borrador</option><option value="published">Publicada</option><option value="suspended">Suspendida</option></select></label>
      <label className="flex items-center gap-2"><input type="checkbox" checked={form.highlighted} onChange={e=>patch({highlighted:e.target.checked})}/>Destacada</label>
      <Button type="submit" disabled={busy}>Guardar estrategia</Button>
    </form>}
    {error&&<p role="status">{error}</p>}
    <div className="space-y-2">{rows.map(s=><article key={s.id} className="flex gap-3 items-center rounded-lg border p-3">
      {s.flyer&&<img src={s.flyer} alt="" className="h-16 w-16 object-contain"/>}
      <div className="flex-1"><strong>{s.title}</strong><p>{s.starts_on} al {s.ends_on}</p><p className="text-muted-foreground">{s.status==="published"?(s.ends_on<day?"Finalizada":s.starts_on>day?"Programada":"Vigente"):s.status==="draft"?"Borrador":"Suspendida"}</p></div>
      <Button variant="outline" disabled={busy} onClick={()=>setForm(s)}>Editar</Button>
    </article>)}</div>
  </CardContent></Card>
}
export function FocusEditor({day}:{day:string}){
  const [week,setWeek]=useState(()=>monday(day))
  const [focus,setFocus]=useState<Focus|null>(null)
  const [query,setQuery]=useState("")
  const [results,setResults]=useState<Product[]>([])
  const [error,setError]=useState("")
  const [busy,setBusy]=useState(false)
  useEffect(()=>{
    let active=true;setFocus(null);setError("");setBusy(true)
    void request<Focus>("/focus?week="+week).then(v=>{if(active)setFocus(v)}).catch(e=>{if(active)setError(e.message)}).finally(()=>{if(active)setBusy(false)})
    return ()=>{active=false}
  },[week])
  async function search(){setBusy(true);setError("");try{setResults((await request<{items:Product[]}>("/focus-products?q="+encodeURIComponent(query))).items)}catch(e){setError(e instanceof Error?e.message:"No se pudo buscar")}finally{setBusy(false)}}
  async function save(){if(!focus)return;setBusy(true);setError("");try{setFocus(await request<Focus>("/focus",{week_start:focus.week_start,revision:focus.revision,items:focus.items.map(({id,reason})=>({id,reason}))}));setError("Foco publicado.")}catch(e){setError(e instanceof Error?e.message:"No se confirmó")}finally{setBusy(false)}}
  return <Card><CardHeader><CardTitle>Foco semanal · productos prioritarios</CardTitle></CardHeader><CardContent className="space-y-3 text-sm">
    <label>Semana (lunes)<input className={field} disabled={busy} type="date" value={week} onChange={e=>{if(e.target.value)setWeek(monday(e.target.value))}}/></label>
    {focus&&<><p>{focus.items.length}/30 variantes · Para todos los vendedores</p>
      <form className="flex gap-2" onSubmit={e=>{e.preventDefault();void search()}}><input className={field} placeholder="Producto, formato o código de barras" value={query} onChange={e=>setQuery(e.target.value)} minLength={2} required/><Button disabled={busy}>Buscar</Button></form>
      <div className="max-h-64 overflow-y-auto">{results.map(p=><div key={p.id} className="flex items-center gap-2 border-b py-2"><span className="flex-1">{p.name} · {p.description} · {p.bar_code}</span><Button variant="outline" disabled={busy||focus.items.length>=30||focus.items.some(x=>x.id===p.id)} onClick={()=>setFocus({...focus,items:[...focus.items,{...p,reason:"Prioridad comercial"}]})}>Agregar</Button></div>)}</div>
      {focus.items.map((p,i)=><article key={p.id} className="space-y-2 rounded-md border p-3"><div className="flex items-center gap-2"><strong className="flex-1">{i+1}. {p.name||"Variante "+p.id} · {p.description}</strong><Button variant="outline" disabled={busy} onClick={()=>setFocus({...focus,items:focus.items.filter(x=>x.id!==p.id)})}>Quitar</Button></div><input className={field} aria-label="Motivo comercial" maxLength={200} value={p.reason} onChange={e=>setFocus({...focus,items:focus.items.map(x=>x.id===p.id?{...x,reason:e.target.value}:x)})}/></article>)}
      <Button disabled={busy||focus.items.some(p=>!p.reason.trim())} onClick={()=>void save()}>Publicar foco semanal</Button>
    </>}
    {error&&<p role="status">{error}</p>}
  </CardContent></Card>
}
