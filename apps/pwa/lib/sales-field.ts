import type {DiscountPolicy,LineKind} from "./discounts"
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
export function isMelinka(catalog:FieldCatalog,id:number,city?:string|null){
  return catalog.melinka.includes(id)||fold(city||"")==="melinka"
}
export function currentPrice(p:FieldProduct,island:boolean,net:boolean,now:number){
  const age=now-Date.parse((island?p.island_at:p.route_at)||"")
  const value=price(p,island,net)
  return age>=0&&age<86400000&&value!=null&&Number.isFinite(Number(value))?Number(value):null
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
  const island=isMelinka(catalog,profile.client.client_id,profile.client.city)
  const products=new Map(catalog.items.map(p=>[p.id,p]))
  const categories=new Set(profile.habitual.map(h=>fold(h.product_type||"")).filter(Boolean))
  const prior=new Set(profile.habitual.map(h=>h.variant_id))
  function add(id:number,reason:string){
    const product=products.get(id)
    if(!product||rows.length>=4||rows.some(r=>r.product.id===id))return
    const stock=available(product,now)
    const gross=currentPrice(product,island,false,now)
    if(stock!=null&&stock>0&&gross!=null)rows.push({product,reason,stock,gross})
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
  // A new client has no category history. Label the source rather than claiming a repeat.
  if(!rows.length&&news?.seller===catalog.seller&&news.date===day&&news.focus.week_start===salesWeek(day)){
    for(const item of news.focus.items)add(item.id,"Foco semanal · "+item.reason)
  }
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

// The publication currently carries a format label, not a foreign key.
// Fail closed for a different size, brand, pack, or ambiguous variant.
const words=(v:string)=>fold(v).replace(/[^a-z0-9]+/g," ").trim()
function ml(text:string){
  const size=text.match(/\b(\d+(?:[.,]\d+)?)\s*(cc|ml|lt|l|litros?)\b/)
  return size?Number(size[1].replace(",","."))*(size[2].startsWith("l")?1000:1):null
}
function format(label:string){
  const text=fold(label)
  const name=words(text.split(/\b\d/)[0])
  const count=Number(text.match(/[x×]\s*(\d+)\s*$/)?.[1])
  return {name,count,size:ml(text)}
}

export function bonusFormat(item:FieldProduct,policy:DiscountPolicy){
  const bonus=format(policy.bonus_label)
  const text=fold(item.name+" "+item.description)
  return !!bonus.size&&bonus.count>0&&ml(text)===bonus.size&&bonus.count===item.units_per_box&&
    words(text).includes(bonus.name.replace(/\s+lata$/,""))&&
    !/\b(pack|maleta|remate|oferta|promo|sin descuento)\b/.test(text)
}

export function productLine(item:FieldProduct,p:DiscountPolicy):LineKind|null{
  const category=words(item.category||"")
  const text=fold([item.name,item.description].join(" "))
  const name=words(item.name)
  const title=words(text)
  if(!name||/\b(ofertas?|remates?|promo(?:cion(?:es)?)?|sin (?:descuento|dcto)|excluid[oa]s?|combo)\b/.test(category+" "+title))return null
  const bonus=format(p.bonus_label)
  if(bonus.name&&title.includes(bonus.name.replace(/\s+lata$/,"")))return null
  const beer=/^cervezas?$/.test(category)
  if(/\b(packs?|maletas?|displays?)\b/.test(title)){
    return beer&&/\b(?:pack|maleta|x)\s*(?:x\s*)?(?:12|18|24)\b/.test(title)?"packs":null
  }
  const size=ml(text)
  const v=format(p.volume_label)
  if(p.volume_enabled&&v.name===name&&v.size&&v.size===size){
    const packaging=text.match(/\bsec\s*(\d+)/)?.[1]
    return v.count>0&&v.count===item.units_per_box&&(!packaging||Number(packaging)===v.count)&&
      !/\b(?:x|×)\s*\d+|\+/.test(text)&&
      words(item.description||"").replace(/\b(?:desechable|botella|cc|ml|sec|\d+)\b/g,"").trim()===""?"volume":null
  }
  if(/^harinas?$/.test(category))return "flour"
  if(beer||/^(abarrotes|bebidas?|aguas?|jugos?|energeticas?|espumantes?|sidras?|granadinas?)$/.test(category)||
    /\b(tetra|garrafas?|botellon|sidra|granadina)\b/.test(title))return "boxes"
  if(size!=null&&size>=187&&size<=1500&&!/\b(ice|lata)\b/.test(title)&&
    /^(vinos?|licores?|piscos?|whisk[ey]+|ron|vodka|gin|tequila)$/.test(category))return "bottles"
  return null
}

export function suggestedQuantity(item:FieldProduct,kind:LineKind,stock:number|null,profile?:SalesClientProfile){
  // Flour equivalents depend on the weight guide, not on the logistics box.
  if(kind==="flour"||stock==null||stock<=0)return null
  const size=kind==="bottles"?1:item.units_per_box
  if(size==null||size<=0||!Number.isSafeInteger(size)||stock<size)return null
  const row=profile?.habitual.find(r=>r.variant_id===item.id)??profile?.not_recent.find(r=>r.variant_id===item.id)
  const mean=row&&row.purchases>=2?Number(row.units)/row.purchases/size:0
  const repeat=Number.isFinite(mean)&&mean>0
  const ideal=repeat?Math.max(1,Math.round(mean)):1
  const count=Math.min(ideal,Math.floor(stock/size),99999)
  return {count,repeat,limited:count<ideal}
}
