import type {FieldProduct,SalesAttentionStatus,SalesToday,SalesPortfolio} from "./api"

export function santiagoDay(now=new Date()){
  return new Intl.DateTimeFormat("sv-SE",{timeZone:"America/Santiago"}).format(now)
}
export function fold(value:string){
  return value.toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g,"").trim()
}
export function units(n:number,box:number|null|undefined){
  if(!box||box<=1||n<box||!Number.isInteger(box))return n.toLocaleString("es-CL")+" un."
  const cases=Math.floor(n/box)
  const extra=n%box
  return cases.toLocaleString("es-CL")+(cases===1?" caja":" cajas")+(extra?" + "+extra.toLocaleString("es-CL")+" un.":"")
}
export function price(p:FieldProduct,island:boolean,net:boolean){
  const amount=island?(net?p.island_net:p.island_price):(net?p.route_net:p.route_price)
  return amount!=null&&amount>0?amount:null
}
export function available(p:FieldProduct,now:number){
  const age=now-Date.parse(p.api_fetched_at||"")
  return age>=0&&age<=7200000?p.available:null
}
export type Visit={seller:string;date:string;journey:number;client:number;status:SalesAttentionStatus;at:string}
export function decide(v:Visit,day:SalesToday){
  if(day.date!==v.date||day.seller?.code!==v.seller||day.journey?.id!==v.journey)return "review"
  const client=day.items.find(c=>c.client_bsale_id===v.client)
  if(!client)return "review"
  if(client.attention?.status===v.status)return "confirmed"
  return client.attention||day.legacy_activity||!day.attention_enabled?"review":"send"
}
export function localPortfolio(source:SalesPortfolio,mode:string,q:string,offset:number,sort:string){
  if(sort==="drop"&&!source.coverage.comparison_complete)throw Error("Faltan cierres para comparar.")
  const rows=source.items.filter(c=>(mode==="all"||(mode==="inactive"?
    (c.days_without_purchase??-1)>=source.recovery_days:c.last_purchase==null))&&
    fold([c.display_name,c.city,c.client_id].join(" ")).includes(fold(q)))
  const score=(c:typeof rows[number])=>Number((sort==="value"?c.net_history:sort==="drop"?c.decline:c.days_without_purchase)??-Infinity)
  rows.sort((a,b)=>(sort==="city"?(a.city||"").localeCompare(b.city||"","es"):score(b)-score(a))||a.display_name.localeCompare(b.display_name,"es"))
  return {...source,items:rows.slice(offset,offset+100),offset,has_more:rows.length>offset+100}
}

export type DraftLine={id:number;count:number}
export function draftSummary(lines:DraftLine[],catalog:FieldProduct[],island:boolean,net:boolean,now:number){
  const items=new Map(catalog.map(item=>[item.id,item]))
  const rows=lines.map(line=>{
    const p=items.get(line.id)
    const value=p?price(p,island,net):null
    const stock=p?available(p,now):null
    const warning=!p?"Variante fuera del catálogo":stock==null?"Stock por confirmar":
      stock<line.count?"Stock insuficiente · "+Math.max(0,stock)+" un. en BC":""
    return {...line,p,value,warning,subtotal:value==null?null:Math.round(value*line.count)}
  })
  const total=rows.some(r=>r.subtotal==null)?null:rows.reduce((sum,r)=>sum+(r.subtotal??0),0)
  return {rows,total}
}
