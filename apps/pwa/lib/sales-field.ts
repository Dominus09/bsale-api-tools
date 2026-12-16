import type {SellerOrders,FieldCatalog,SalesClientProfile,SalesPublications,FieldProduct,SalesAttentionStatus,SalesToday,SalesPortfolio} from "./api"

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
    (c.days_without_purchase??-1)>=source.recovery_days:mode==="no_geo"?c.no_geo===true:mode==="no_phone"?c.no_phone===true:c.last_purchase==null))&&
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

export function salesWeek(day:string){
  const monday=new Date(day+"T12:00:00Z")
  monday.setUTCDate(monday.getUTCDate()-((monday.getUTCDay()+6)%7))
  return monday.toISOString().slice(0,10)
}

export function suggestedMix(profile:SalesClientProfile,catalog:FieldCatalog,news:SalesPublications|null,now:number){
  const day=santiagoDay(new Date(now))
  const rows:{product:FieldProduct;reason:string;stock:number;gross:number}[]=[]
  if(profile.date!==day||catalog.date!==day)return rows
  const island=catalog.melinka.includes(profile.client.client_id)||fold(profile.client.city||"")==="melinka"
  const products=new Map(catalog.items.map(p=>[p.id,p]))
  const categories=new Set(profile.habitual.map(h=>fold(h.product_type||"")).filter(Boolean))
  const prior=new Set(profile.habitual.map(h=>h.variant_id))
  function add(id:number,reason:string){
    const product=products.get(id)
    if(!product||rows.length>=4||rows.some(r=>r.product.id===id))return
    const stock=available(product,now)
    const gross=price(product,island,false)
    const age=now-Date.parse((island?product.island_at:product.route_at)||"")
    if(stock!=null&&stock>0&&gross!=null&&age>=0&&age<86400000)rows.push({product,reason,stock,gross})
  }
  const focus=new Map<number,string>()
  if(news?.seller===catalog.seller&&news.date===day&&news.focus.week_start===salesWeek(day)){
    for(const item of news.focus.items){
      const category=fold(products.get(item.id)?.category||"")
      if(prior.has(item.id)||categories.has(category))focus.set(item.id,item.reason)
    }
  }
  const previous=profile.coverage.recent_complete?profile.not_recent:[]
  const missed=new Set(previous.map(p=>p.variant_id))
  const regular=[...previous,...profile.habitual].filter(h=>h.purchases>=2)
  function repeat(h:typeof regular[number]){
    const label=missed.has(h.variant_id)?"Sin compra en 30 días":"Reposición · "+h.purchases+" compras"
    add(h.variant_id,label+(focus.has(h.variant_id)?" · Foco: "+focus.get(h.variant_id):""))
  }
  for(const h of regular){repeat(h);if(rows.length===2)break}
  for(const [id,reason] of focus)add(id,"Foco semanal · "+reason)
  regular.forEach(repeat)
  return rows
}

// Only compare the two closed 30-day windows when both are complete.
// The API returns decline = prior net (after credit notes) minus current net.
export function netTrend({stats,coverage}:SalesClientProfile){
  if(!coverage.recent_complete||!coverage.comparison_complete||stats.net_30d==null||stats.decline==null)return null
  const change=-Number(stats.decline)
  const prior=Number(stats.net_30d)-change
  if(!Number.isFinite(prior)||!Number.isFinite(change)||prior<=0)return null
  return {prior,change,percent:Math.round(1000*change/prior)/10}
}

type OrderRow=SellerOrders["items"][number]
export function routeProgress(day:SalesToday,waiting:Map<number,Visit>,row?:OrderRow){
  const status=new Map<number,SalesAttentionStatus|"pending">()
  let attended=0, missed=0, local=0
  for(const c of day.items){
    const id=c.client_bsale_id
    const queued=waiting.get(id)
    const state=c.attention?.status??queued?.status??"pending"
    if(queued&&!c.attention)local++
    if(state==="done")attended++
    if(state==="not_done")missed++
    status.set(id,state)
  }
  const pending=day.items.length-attended-missed
  const coverage=day.planned?Math.round(100*attended/day.planned):null
  const types={done:0,not_done:0,pending:0,outside:0}
  const buyers=new Set<number>()
  let unidentified=0
  // A buyer may have several orders. An order never marks a visit.
  if(row?.synced&&row.code===day.seller?.code){
    for(const {client} of row.details){
      if(!client){unidentified++;continue}
      if(buyers.has(client))continue
      buyers.add(client)
      types[status.get(client)??"outside"]++
    }
    if(row.orders===row.details.length&&row.customers===buyers.size){
      const effectiveness=attended?Math.round(100*types.done/attended):null
      return {attended,missed,pending,coverage,local,status,orders:{buyers,types,unidentified,effectiveness}}
    }
  }
  return {attended,missed,pending,coverage,local,status,orders:null}
}
