export const kinds = {1:"Boletas",6:"Facturas",9:"Notas de crédito",25:"Vale venta"}
export type Kind = keyof typeof kinds
export type Row = {
  day:string
  kind:Kind
  status:string|null
  checked:string|null
  expected:number|null
  pending_numbers:(number|null)[]|null
  units:number
  unknown_units:number
  adjustments:number
  linked:number
  review:number
  stored:number
  docs:number
  gross:number|null
  net:number|null
  zeros:(number|null)[]|null
  incomplete:number
  listed:number
  mismatch:number
}
export type Snapshot = {today:string;start:string;rows:Row[]}
export function issues(r:Row){
  const errors:string[]=[]
  if(!r.status) errors.push("Sin descarga")
  else if(r.status!=="complete") errors.push(r.status==="blocked"?"Bloqueado":r.status==="loading"?"En carga":"Pendiente")
  if(r.expected!=null&&r.expected!==r.stored) errors.push(r.stored+" de "+r.expected+" documentos")
  if(r.status==="complete"&&(r.expected!==r.listed||r.mismatch)) errors.push("Diferencia con listado Bsale")
  if(r.review) errors.push(r.review+" vales por revisar, excluidos")
  if(r.unknown_units) errors.push(r.unknown_units+" documentos sin unidades confirmadas")
  if(r.pending_numbers?.length) errors.push("Folios pendientes · "+r.pending_numbers.map(n=>n??"sin folio").join(", "))
  if(r.incomplete) errors.push("Detalle incompleto")
  if(r.net==null||r.gross==null) errors.push("Falta monto")
  return errors
}
export function total(rows:Row[],signed=true){
  function amount(field:"gross"|"net"){
    if(rows.some(r=>r[field]==null)) return null
    return rows.reduce((a,r)=>a+(signed&&r.kind===9?-1:1)*r[field]!,0)
  }
  return {docs:rows.reduce((n,r)=>n+r.docs,0),gross:amount("gross"),net:amount("net")}
}
export function groups(rows:Row[],month=false){
  const map=new Map<string,Row[]>()
  for(const r of rows){
    const key=month?r.day.slice(0,7):r.day
    if(!map.has(key))map.set(key,[])
    map.get(key)!.push(r)
  }
  return [...map].map(([key,items])=>({
    key,items,ok:items.every(r=>!issues(r).length),zero:items.some(r=>r.zeros?.length),
    ...total(items)
  }))
}
export function coverage(data:Snapshot){
  // The API returns one row per day and kind, newest first. Today stays provisional.
  const closed=groups(data.rows.filter(r=>r.day<data.today))
  const firstGap=closed.slice().reverse().find(g=>!g.ok)
  const through=closed.find(g=>g.ok&&(!firstGap||g.key<firstGap.key))
  const latest=data.rows.map(r=>r.checked?Date.parse(r.checked):0).reduce((a,b)=>Math.max(a,b),0)
  return {through:through?.key,latest,closed,gaps:closed.filter(g=>!g.ok),zeros:closed.filter(g=>g.zero)}
}

export function quantities(rows:Row[],signed=true){
  if(!rows.length||rows.some(r=>r.unknown_units||r.units==null||r.incomplete))return null
  return rows.reduce((a,r)=>a+(signed&&r.kind===9?-1:1)*r.units,0)
}
