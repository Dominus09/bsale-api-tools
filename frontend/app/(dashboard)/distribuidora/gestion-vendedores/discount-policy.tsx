"use client"

const arrays={boxes:"Cajas",flour:"Harinas",bottles:"Licores y vinos",bonus:"Cajas de comodín para subir al siguiente tramo"}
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
    <legend className="px-2 font-semibold">Descuentos por cantidad</legend>
    <p className="text-muted-foreground">Elige una categoría y escribe la cantidad mínima para cada descuento.</p>
    {(Object.keys(arrays) as (keyof typeof arrays)[]).map(k=><details className="border-b pb-3" key={k} open={k==="boxes"}>
      <summary className="cursor-pointer font-semibold">{arrays[k]} · {p[k].length} tramos</summary>
      <div className="mt-2 divide-y">
        {p[k].map((v,i)=><label key={i} className="flex flex-wrap items-center py-2 gap-2">
          {k==="bonus"?"Sumar":"Desde"}
          <input className="w-20 border rounded-lg p-2 bg-background text-center" type="number" required value={v||""} min={1} max={100000}
            onChange={e=>change({...p,[k]:p[k].map((x,j)=>i===j?Number(e.target.value):x)})}/>
          {k==="bottles"?"unidades":k==="flour"?"sacos":"cajas"}
          <strong className="ml-auto">{k==="bonus"?(i+1)+"% → "+(i+2):i+1}%</strong>
          {(k==="bonus"?i+2:i+1)>p.seller_cap&&<small className="text-amber-600">Gerencia</small>}
        </label>)}
      </div>
    </details>)}
    <details><summary className="cursor-pointer font-semibold">Comodín, topes y recuperación</summary>
    <label className="block">Comodín · producto y formato<input className={field} maxLength={100} required value={p.bonus_label} onChange={e=>change({...p,bonus_label:e.target.value})}/></label>
    <div className="grid gap-2 md:grid-cols-3">{numberField("seller_cap")}{numberField("pack_cap")}{numberField("bonus_cap")}</div>
    <p className="text-muted-foreground">El máximo automático es 8%. Con ese tope, los tramos del 9% y 10% requieren factura y aprobación de gerencia por pedido. Las maletas tienen un máximo de 8%.</p>
    <label className="flex gap-2 font-semibold"><input type="checkbox" checked={p.recovery_enabled} onChange={e=>change({...p,recovery_enabled:e.target.checked})}/>Recuperación · un uso por período, sin acumular</label>
    {p.recovery_enabled&&<div className="grid gap-2 md:grid-cols-2">{numberField("recovery_days")}{numberField("recovery_rate")}</div>}
    </details>
  </fieldset>
}
