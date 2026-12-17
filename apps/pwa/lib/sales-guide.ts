import type {BuyingSignal,FieldCatalog,FieldProduct,SalesClientProfile,SalesPublications} from "./api"
import {available,bonusOpportunity,currentPrice,fold,isMelinka,priceOrder,salesWeek,santiagoDay,units,type DraftLine} from "./sales-field.ts"
import {simulate,type DiscountPolicy} from "./discounts.ts"

export const guideCategories = ["Abarrotes","Cervezas","Bebidas"]
const aliases = new Map([
  ["abarrots","abarrotes"],["abarotes","abarrotes"],["abarrote","abarrotes"],
  ["cerveza","cervezas"],["chelas","cervezas"],["bebida","bebidas"]
])

export function guideQuery(input:string) {
  const key=fold(input)
  return aliases.get(key) ?? key
}

function historyFor(profile:SalesClientProfile) {
  const signals=new Map<number,BuyingSignal>()
  for(const row of [...profile.habitual,...profile.not_recent]) {
    signals.set(row.variant_id,{...row,typical_units:Number(row.units)/row.purchases})
  }
  for(const row of profile.buying_signals??[]) signals.set(row.variant_id,row)
  return signals
}

export function typicalSpend(profile:SalesClientProfile) {
  const amounts=profile.recent_purchases
    .filter(row=>[1,6].includes(row.document_type_id))
    .map(row=>Number(row.amount)).filter(value=>value>0&&Number.isFinite(value))
    .sort((a,b)=>a-b)
  if(amounts.length<3)return null
  const middle=Math.floor(amounts.length/2)
  return Math.round((amounts[middle]+amounts[Math.floor((amounts.length-1)/2)])/2)
}

type Context={
  profile:SalesClientProfile
  catalog:FieldCatalog
  news:SalesPublications|null
  policy:DiscountPolicy|null
  now:number
  lines:DraftLine[]
  query:string
  skip:number[]
  smaller:boolean
  quantities:Record<number,number>
  limit:number
}
type Signal={label:string;reason:string;score:number}
type Idea=Signal & {
  product:FieldProduct
  stock:number
  price:number
  step:number
  count:number
  previous?:BuyingSignal
}

function personalSignal(h:BuyingSignal,day:string,recent:boolean):Signal {
  const days=Math.floor((Date.parse(day)-Date.parse(h.last_purchase))/86400000)
  const cycle=h.interval_days && Math.round(h.interval_days)
  const rhythm=cycle?" · Solía pedirlo cada "+cycle+" días":""
  if(recent && h.purchases>=2 && days>30 && (!cycle || days>=cycle*1.5)) {
    return {label:"Recuperar",reason:days+" días sin pedirlo"+rhythm,score:90}
  }
  if(recent && cycle && days>=cycle*.85) {
    return {label:"Reponer",reason:"Cada "+cycle+" días en promedio · Ya van "+days,score:86}
  }
  const reason=h.purchases===1?"Una compra registrada":h.purchases+" compras registradas"
  return {label:"Historial",reason:reason+(days>=1?" · Última hace "+days+" días":""),score:cycle?20:45}
}

function marketFor(catalog:FieldCatalog,profile:SalesClientProfile) {
  const trending=new Map<number,Signal>()
  const pairs=new Map<number,Map<number,Signal>>()
  const city=fold(profile.client.city||"")
  const names=new Map(catalog.items.map(item=>[item.id,item.name]))
  for(const row of catalog.market??[]) {
    if(!city || fold(row.city)!==city)continue
    if("anchor" in row) {
      const anchor=names.get(row.anchor)
      if(!anchor)continue
      const related=pairs.get(row.variant)??new Map<number,Signal>()
      related.set(row.anchor,{label:"Complemento",score:80,
        reason:row.together+" de "+row.buyers+" locales que llevan "+anchor+" los compraron juntos"})
      pairs.set(row.variant,related)
    } else if(row.buyers>=row.stores*.4 && row.repeat>=row.buyers/2) {
      trending.set(row.variant,{label:"Se vende en la zona",score:64+10*row.repeat/row.stores,
        reason:row.buyers+" de "+row.stores+" locales lo pidieron · "+row.repeat+" repitieron en 30 días"})
    }
  }
  return {trending,pairs}
}

function bestSignal(signals:(Signal|undefined)[]) {
  return signals.filter((s):s is Signal=>!!s).sort((a,b)=>b.score-a.score)[0]
}

export function guidedSelection(context:Context):Idea[] {
  const {profile,catalog,news,policy,now,lines,query,skip,limit,smaller,quantities}=context
  const day=santiagoDay(new Date(now))
  if(profile.date!==day || catalog.date!==day)return []
  const island=isMelinka(catalog,profile.client.client_id,profile.client.city)
  const history=historyFor(profile)
  const anchors=new Set(lines.map(row=>row.id))
  const blocked=new Set(skip)
  const focus=new Map<number,string>()
  if(news?.seller===catalog.seller && news.date===day && news.focus.week_start===salesWeek(day)) {
    for(const item of news.focus.items)focus.set(item.id,item.reason)
  }
  const {trending,pairs}=marketFor(catalog,profile)
  const categories=new Set(catalog.items.filter(p=>history.has(p.id)||anchors.has(p.id)).map(p=>p.category).filter(Boolean))
  const search=guideQuery(query)
  const exactCategory=!!search&&catalog.items.some(p=>fold(p.category||"")===search)
  const words=search.split(/\s+/)
  const candidates=catalog.items.flatMap(product=>{
    const {id,category,units_per_box:size}=product
    if(anchors.has(id)||blocked.has(id))return []
    if(exactCategory && fold(category||"")!==search)return []
    if(search&&!exactCategory) {
      const text=fold([product.name,product.description,category,product.code,product.bar_code].join(" "))
      if(!words.every(word=>text.includes(word)))return []
    }
    const stock=available(product,now)
    const price=currentPrice(product,island,false,now)
    if(!price||stock==null||!Number.isFinite(stock)||stock<1)return []
    const previous=history.get(id)
    const fullCase=size&&Number.isSafeInteger(size)&&size>1&&size<=stock
    const step=fullCase&&(!previous?.typical_units||previous.typical_units>=size)?size:1
    const personal=previous&&personalSignal(previous,day,profile.coverage.recent_complete)
    const priority=focus.has(id)?{label:"Foco semanal",score:72,reason:focus.get(id)||"Prioridad comercial de la semana"}:undefined
    const local=search||!categories.size||categories.has(category)?trending.get(id):undefined
    const fallback=search?{label:"Catálogo",score:1,reason:category||"Disponible en BC"}:undefined
    const signal=bestSignal([personal,local,priority,fallback])
    if(!signal&&!pairs.has(id))return []
    return [{product,step,stock:Math.floor(stock),price,previous,signal}]
  })
  const selected:Idea[]=[]
  const pending=lines.slice()
  const typical=typicalSpend(profile)
  while(selected.length<limit) {
    const order=priceOrder(pending,catalog,island,now,policy,simulate)
    const bonus=bonusOpportunity(catalog,order,policy,simulate,island,skip,now)
    let best:Idea|undefined
    for(const item of candidates) {
      const {product,price,stock,step,previous}=item
      if(anchors.has(product.id))continue
      const related=pairs.get(product.id)
      const pair=related&&Array.from(anchors).map(id=>related.get(id)).find(Boolean)
      let signal=bestSignal([item.signal,pair])
      if(!signal)continue
      const usual=previous?.typical_units||step
      const multiplier=smaller?1:Math.max(1,Math.floor(usual/step))
      const affordable=typical?Math.max(1,Math.floor((typical-(order.gross??0))/(price*step))):multiplier
      let count=step*Math.min(multiplier,affordable)
      if(!smaller&&bonus?.p.id===product.id&&bonus.count<=usual&&bonus.count<=step*affordable
          && (!quantities[product.id]||quantities[product.id]===bonus.count)) {
        count=bonus.count
        signal={label:"Mejora el descuento",score:96,reason:bonus.reason}
      }
      const manual=quantities[product.id]
      const max=Math.floor(Math.min(stock,999999)/step)*step
      count=Math.min(max,manual?Math.max(1,Math.floor(manual/step))*step:count)
      // Prefer variety over filling the three slots with similar formats.
      let score=signal.score
      if(selected.some(other=>other.label===signal.label))score-=18
      if(selected.some(other=>other.product.name===product.name))score-=36
      if(typical&&(order.gross??0)+price*count>typical)score-=20
      if(focus.has(product.id))score+=4
      if(!best||score>best.score)best={...item,...signal,score,count}
    }
    if(!best)break
    selected.push(best)
    anchors.add(best.product.id)
    pending.push({id:best.product.id,count:best.count})
  }
  return selected
}

export function spokenLine(item:Idea,includeFormat=false) {
  const quantity=units(item.count,item.product.units_per_box)
    .replace(/^1 caja$/,"una caja").replace(/^1 un[.]$/,"una unidad").replace(/ un[.]$/," unidades")
  const format=includeFormat?item.product.description?.replace(/\s*\(SEC\s*\d+\)\s*$/i,""):""
  const name=[item.product.name,format].filter(Boolean).join(" ").toLocaleLowerCase("es-CL")
  return quantity+" de "+name
}
