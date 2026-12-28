export const kinds = {1:"Boleta electrónica",6:"Facturas",9:"Notas de crédito",10:"Boleta manual",25:"Vale venta"}
export type Kind = keyof typeof kinds
export type Row = {
  day:string
  kind:Kind
  status:string|null
  checked:string|null
  expected:number|null
  pending_numbers:(number|null)[]|null
  units:number|null
  unknown_units:number
  adjustments:number
  linked:number
  review:number
  stored:number
  docs:number
  gross:number|null
  net:number|null
  commercial_gross?:number|null
  commercial_net?:number|null
  precision_docs?:number
  stale_precision?:number
  zeros:(number|null)[]|null
  incomplete:number
  listed:number
  mismatch:number
}
export type Snapshot = {today:string;start:string;rows:Row[];untracked_types?:{id:number;name:string}[]}

export function reportRows(data:Snapshot,commercial:boolean){
  const types=(Object.keys(kinds).map(Number) as Kind[]).filter(k=>commercial||k!==25)
  const bySlot=new Map(data.rows.map(r=>[r.day+"/"+r.kind,r]))
  const rows:Row[]=[]
  // A missing day or type must break coverage, even if the other types are complete.
  for(let t=Date.parse(data.today),start=Date.parse(data.start);t>=start;t-=86400000){
    const day=new Date(t).toISOString().slice(0,10)
    for(const kind of types){
      const r=bySlot.get(day+"/"+kind)
      if(!r){
        rows.push({day,kind,status:null,checked:null,expected:null,pending_numbers:null,
          units:null,unknown_units:0,adjustments:0,linked:0,review:0,stored:0,docs:0,
          gross:null,net:null,zeros:null,incomplete:0,listed:0,mismatch:0})
        continue
      }
      rows.push(commercial?{...r,
        gross:r.commercial_gross===undefined?r.gross:r.commercial_gross,
        net:r.commercial_net===undefined?r.net:r.commercial_net
      }:r)
    }
  }
  return {types,rows,legacy:!data.rows.some(r=>r.kind===10)}
}
export function precisionCounts(rows:Row[]){
  return rows.reduce((counts,r)=>({
    used:counts.used+(r.precision_docs??0),
    stale:counts.stale+(r.stale_precision??0)
  }),{used:0,stale:0})
}
export function issues(r:Row){
  const errors:string[]=[]
  if(!r.status) errors.push("Sin descarga")
  else if(r.status!=="complete") errors.push(r.status==="blocked"?"Bloqueado":r.status==="loading"?"En carga":"Pendiente")
  if(r.expected!=null&&r.expected!==r.stored) errors.push(r.stored+" de "+r.expected+" documentos")
  if(r.status==="complete"&&(r.expected!==r.listed||r.mismatch)) errors.push("Diferencia con listado Bsale")
  if(r.review) errors.push(r.kind===10
    ? (r.review===1?"1 boleta manual excluida":r.review+" boletas manuales excluidas")+" por folio repetido o ausente"
    : r.review===1?"1 vale por revisar, excluido":r.review+" vales por revisar, excluidos")
  if(r.unknown_units) errors.push(r.unknown_units+" documentos sin unidades confirmadas")
  if(r.pending_numbers?.length) errors.push("Folios pendientes · "+r.pending_numbers.map(n=>n??"sin folio").join(", "))
  if(r.incomplete) errors.push("Detalle incompleto")
  if(r.net==null||r.gross==null) errors.push("Falta monto")
  return errors
}
export function total(rows:Row[],signed=true){
  function amount(field:"gross"|"net"){
    if(rows.some(r=>r[field]==null)) return null
    // The API provides six decimal places. Multi-year totals in millionths
    // can exceed Number.MAX_SAFE_INTEGER. Round only the final period to CLP.
    const sum=rows.reduce((a,r)=>{
      const micros=BigInt(Math.round(r[field]!*1_000_000))
      return signed&&r.kind===9?a-micros:a+micros
    },BigInt(0))
    return Number((sum+BigInt(sum<0?-500_000:500_000))/BigInt(1_000_000))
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
  return rows.reduce((a,r)=>a+(signed&&r.kind===9?-1:1)*r.units!,0)
}
