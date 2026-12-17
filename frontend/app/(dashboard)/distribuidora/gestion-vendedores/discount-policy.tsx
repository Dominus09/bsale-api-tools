"use client"

const arrays={boxes:"01 · Cajas",flour:"02 · Harinas",bottles:"03 · Unidades de licores y vinos",bonus:"Cajas de comodín para subir al siguiente tramo"}
const numbers={seller_cap:"Máximo vendedor (%)",pack_cap:"Máximo maletas (%)",bonus_cap:"Máximo del comodín (%)",volume_min:"Cajas mínimas",volume_rate:"Descuento especial (%)",recovery_days:"Días sin comprar",recovery_rate:"Recuperación (%)"}
export type Policy=Record<keyof typeof arrays,number[]>&Record<keyof typeof numbers,number>&{
  bonus_label:string;volume_label:string;volume_enabled:boolean;recovery_enabled:boolean
}
export async function loadPolicy(file:File){
  if(file.size>32000)throw Error("La matriz debe pesar menos de 32 KB.")
  const {policy:p,title,description}=JSON.parse(await file.text())
  if(typeof title!=="string"||typeof description!=="string"||!p||
    typeof p.bonus_label!=="string"||typeof p.volume_label!=="string"||
    typeof p.volume_enabled!=="boolean"||typeof p.recovery_enabled!=="boolean"||
    Object.keys(numbers).some(k=>!Number.isInteger(p[k]))||
    Object.keys(arrays).some(k=>!Array.isArray(p[k])||!p[k].length||p[k].length>30||!p[k].every(Number.isInteger))){
    throw Error("Revisa el formato de la matriz.")
  }
  return {policy:p as Policy,title:title as string,description:description as string}
}
const field="w-full min-w-0 rounded-md border bg-background p-2"
export function PolicyEditor({policy:p,change}:{policy:Policy;change:(value:Policy)=>void}){
  function numberField(key:keyof typeof numbers){
    return <label>{numbers[key]}<input className={field} required type="number" min={1} max={key==="seller_cap"||key==="pack_cap"?8:key==="recovery_days"?180:key==="volume_min"?100000:99}
      value={p[key]||""} onChange={e=>change({...p,[key]:Number(e.target.value)})}/></label>
  }
  return <fieldset className="space-y-4 rounded-xl border p-4 md:col-span-2">
    <legend className="px-2 font-semibold">Matriz de ruta</legend>
    <p className="text-muted-foreground">Cada celda indica el mínimo para el porcentaje señalado. El comodín se evalúa una sola vez en cada grupo elegible.</p>
    {(Object.keys(arrays) as (keyof typeof arrays)[]).map(k=><div key={k}>
      <strong>{arrays[k]}</strong>
      <div className="mt-2 grid grid-cols-4 gap-2 lg:grid-cols-6">
        {p[k].map((v,i)=><label key={i} className="text-xs">{k==="bonus"?String(i+1)+" → "+(i+2):i+1}%
          <input className={field} type="number" required value={v||""} min={1} max={100000}
            onChange={e=>change({...p,[k]:p[k].map((x,j)=>i===j?Number(e.target.value):x)})}/>
        </label>)}
      </div>
    </div>)}
    <label className="block">Comodín · producto y formato<input className={field} maxLength={100} required value={p.bonus_label} onChange={e=>change({...p,bonus_label:e.target.value})}/></label>
    <div className="grid gap-2 md:grid-cols-3">{numberField("seller_cap")}{numberField("pack_cap")}{numberField("bonus_cap")}</div>
    <p className="text-muted-foreground">El máximo automático es 8%. Con ese tope, los tramos del 9% y 10% requieren factura y aprobación de gerencia por pedido. Las maletas tienen un máximo de 8%.</p>
    <label className="flex gap-2 font-semibold"><input type="checkbox" checked={p.volume_enabled} onChange={e=>change({...p,volume_enabled:e.target.checked})}/>Acción por volumen autorizada por Gerencia</label>
    {p.volume_enabled&&<div className="grid gap-2 md:grid-cols-3"><label>Producto y formato<input className={field} maxLength={100} required value={p.volume_label} onChange={e=>change({...p,volume_label:e.target.value})}/></label>
      {numberField("volume_min")}{numberField("volume_rate")}</div>}
    <label className="flex gap-2 font-semibold"><input type="checkbox" checked={p.recovery_enabled} onChange={e=>change({...p,recovery_enabled:e.target.checked})}/>Recuperación · un uso por período, sin acumular</label>
    {p.recovery_enabled&&<div className="grid gap-2 md:grid-cols-2">{numberField("recovery_days")}{numberField("recovery_rate")}</div>}
  </fieldset>
}
