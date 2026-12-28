import type {BuyingSignal,FieldCatalog,FieldProduct,SalesClientProfile,SalesOpportunities,SalesOpportunity,OpportunityProduct} from "./api"
import {available,bonusOpportunity,currentPrice,fold,isMelinka,priceOrder,santiagoDay,units,type DraftLine} from "./sales-field.ts"
import {simulate,type DiscountPolicy} from "./discounts.ts"

const aliases = new Map([
  ["abarrots","abarrotes"],["abarotes","abarrotes"],["abarrote","abarrotes"],
  ["cerveza","cervezas"],["chelas","cervezas"],["bebida","bebidas"]
])

export function guideQuery(input:string) {
  const key=fold(input)
  return aliases.get(key) ?? key
}

// A cached route can outlive a login, a change of seller or the commercial day.
export function clientOpportunity(data:SalesOpportunities|null,id:number,seller:string|undefined,day:string){
  if(!data?.complete||!seller||data.date!==day||data.seller!==seller)return
  const item=data.items.find(row=>row.id===id&&row.seller===seller)
  if(!item)return
  return data.products_complete?item:{...item,products:[]}
}

export function volumeChange(item:OpportunityProduct){
  return units(item.before_units,item.units_per_box)+" → "+units(item.recent_units,item.units_per_box)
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

export type GuideMode="plan"|"known"|"lost"|"new"
type Context={
  profile:SalesClientProfile
  opportunity?:SalesOpportunity
  catalog:FieldCatalog
  policy:DiscountPolicy|null
  now:number
  lines:DraftLine[]
  query:string
  category?:string
  mode?:GuideMode
  startWith?:number
  skip:number[]
  smaller:boolean
  quantities:Record<number,number>
  limit:number
}
type Signal={label:string;reason:string;score:number}
type Idea=Signal & {
  product:FieldProduct
  stock:number
  maximum:number
  price:number
  step:number
  count:number
  previous?:BuyingSignal
}

function personalSignal(h:BuyingSignal,day:string,recent:boolean) {
  const days=Math.floor((Date.parse(day)-Date.parse(h.last_purchase))/86400000)
  const cycle=h.interval_days && Math.round(h.interval_days)
  const rhythm=cycle?" · Cada "+cycle+" días":""
  const times=h.purchases===1?"Una compra":h.purchases+" compras"
  const repeat=Math.min(12,Math.log2(h.purchases+1)*3)
  if(recent && h.purchases>=2 && days>30 && (!cycle || days>=cycle*1.5)) {
    return {label:"Recuperar",reason:times+" · "+days+" días sin pedirlo"+rhythm,score:90+repeat,early:false}
  }
  if(recent && cycle && days>=cycle*.85) {
    return {label:"Reponer",reason:times+rhythm+" · Ya van "+days,score:85+repeat,early:false}
  }
  // Missing days cannot be interpreted as lost demand.
  const early=!!(recent && days<(cycle?cycle*.85:3))
  return {label:"Historial",reason:times+(h.purchases===1?" registrada":" registradas")+rhythm,early,
    score:early?20:(h.purchases>1?74:56)+repeat}
}

function marketFor(catalog:FieldCatalog,profile:SalesClientProfile) {
  const trending=new Map<number,Signal>()
  const pairs=new Map<number,Map<number,Signal>>()
  const city=fold(profile.client.city||"")
  const names=new Map(catalog.items.map(item=>[item.id,item.name]))
  function link(variant:number,anchor:number,signal:Signal) {
    const related=pairs.get(variant)??new Map<number,Signal>()
    if((related.get(anchor)?.score??0)<signal.score)related.set(anchor,signal)
    pairs.set(variant,related)
  }
  for(const row of catalog.market??[]) {
    const route=row.city===""
    if(!route&&(!city||fold(row.city)!==city))continue
    const area=route?"la ruta":"la zona"
    if("anchor" in row) {
      const anchor=names.get(row.anchor)
      if(!anchor||row.together<3)continue
      link(row.variant,row.anchor,{label:"Complemento",score:(route?65:70)+10*row.together/row.buyers,
        reason:row.together+" de "+row.buyers+" locales de "+area+" que llevan "+anchor+" los compraron juntos"})
    } else if(row.stores>=5 && row.buyers>=(route?5:3) && row.repeat>=2) {
      const score=(route?39:47)+8*row.repeat/row.buyers+Math.min(10,2*Math.log2(row.buyers))
      if((trending.get(row.variant)?.score??0)<score)
        trending.set(row.variant,{label:"Se vende en "+area,score,
          reason:row.buyers+" de "+row.stores+" locales lo pidieron · "+row.repeat+" repitieron en 30 días"})
    }
  }
  for(const h of profile.buying_signals??[]) {
    const name=names.get(h.variant_id)
    if(!name)continue
    for(const row of h.linked??[])if(row.together>=2)
      link(row.variant,h.variant_id,{label:"Suele llevarlos juntos",score:96+10*row.together/h.purchases,
        reason:"Lo llevó con "+name+" en "+row.together+" de "+h.purchases+" compras de ese producto"})
  }
  return {trending,pairs}
}

// BC stock is a reference, not a reservation. Never turn a shortage into
// a suggestion to buy loose units. Manual orders keep their own stock rules.
function supply(product:FieldProduct,previous:BuyingSignal|undefined,now:number) {
  const stock=available(product,now)
  const box=product.units_per_box
  if(stock==null||!Number.isFinite(stock)||!box||!Number.isSafeInteger(box)||box<1||stock<3*box)return null
  const usual=Number(previous?.typical_units)||box
  const step=usual<box?1:box
  const maximum=Math.floor(Math.min(stock-box,999999)/step)*step
  const target=Math.max(step,Math.floor(usual/step)*step)
  if(target>maximum)return null
  return {step,maximum,target,stock:Math.floor(stock),depth:stock/box}
}

function bestSignal(signals:(Signal|undefined)[]) {
  return signals.filter((s):s is Signal=>!!s).sort((a,b)=>b.score-a.score)[0]
}

export function guidePool(context:Context) {
  const {profile,catalog,now,lines,query,skip,category="",mode="plan"}=context
  const day=santiagoDay(new Date(now))
  const island=isMelinka(catalog,profile.client.client_id,profile.client.city)
  const history=historyFor(profile)
  const offer=context.opportunity
  const changes=new Map((offer?.id===profile.client.client_id&&offer.seller===catalog.seller&&!offer.ordered_today
    ?offer.products:[]).map(p=>[p.variant_id,p]))
  const anchors=new Set(lines.map(row=>row.id))
  const blocked=new Set(skip)
  const {trending,pairs}=marketFor(catalog,profile)
  const affinity=new Map<string,number>()
  for(const p of catalog.items) {
    const key=fold(p.category||"")
    if(key)affinity.set(key,(affinity.get(key)??0)+(history.get(p.id)?.purchases??0)+(anchors.has(p.id)?5:0))
  }
  const search=guideQuery(query)
  const exact=!!search&&catalog.items.some(p=>fold(p.category||"")===search)
  const words=search.split(/\s+/)
  const categories=new Map<string,string>()
  const counts={known:0,lost:0,new:0}
  const known:{product:FieldProduct;reason:string;priority:number}[]=[]
  let low=0
  const current=profile.date===day&&catalog.date===day
  const candidates=catalog.items.flatMap(product=>{
    const {id}=product
    if(!current||anchors.has(id)||blocked.has(id))return []
    const key=fold(product.category||"")
    const previous=history.get(id)
    const price=currentPrice(product,island,false,now)
    if(!price)return []
    const supplyInfo=supply(product,previous,now)
    if(supplyInfo&&key)categories.set(key,product.category!.trim())
    if(category&&category!==key)return []
    if(exact && key!==search)return []
    if(search&&!exact) {
      const text=fold([product.name,product.description,key,product.code,product.bar_code].join(" "))
      if(!words.every(word=>text.includes(word)))return []
    }
    if(!supplyInfo){
      if(previous&&available(product,now)!=null&&product.units_per_box)low++
      return []
    }
    // A 28-day total is not an order size. Keep the usual quantity, stock guard,
    // buying cycle and the same price/discount engine as any other proposal.
    const change=changes.get(id)
    const rhythm=previous&&personalSignal(previous,day,profile.coverage.recent_complete)
    const personal=change&&(!previous||previous.last_purchase<=change.last_purchase)?{
      label:change.status==="lost"?"Recuperar":"Bajó la compra",
      reason:volumeChange(change)+" · Períodos de 28 días",
      score:change.status==="lost"?150:125,
      early:rhythm?.early??(Date.parse(day)-Date.parse(change.last_purchase)<3*86400000)
    }:rhythm
    const local=trending.get(id)
    const observed=search||category
    const fallback=observed?{label:"Alternativa",score:1,reason:"Por tu búsqueda · Sin compras registradas de este cliente"}:undefined
    if(personal){
      counts.known++
      known.push({product,priority:personal.score,reason:previous?personal.label+" · "+previous.purchases+
        (previous.purchases===1?" compra":" compras")+" · "+previous.last_purchase.split("-").reverse().join("/"):personal.reason})
    }
    if(personal?.label==="Recuperar")counts.lost++
    const inOrder=lines.some(line=>pairs.get(id)?.has(line.id))
    if(!personal&&(local||fallback||inOrder))counts.new++
    if(mode==="lost"&&personal?.label!=="Recuperar")return []
    if(mode==="known"&&!personal)return []
    if(mode==="new"&&(personal||!(local||fallback||inOrder)))return []
    if(mode==="plan"&&!search&&!category&&personal?.early&&context.startWith!==id)return []
    if(!personal&&!local&&!fallback&&!pairs.has(id))return []
    const relevance=Math.min(8,2*Math.log2(1+(affinity.get(key)??0)))
    const cheaper=Number(previous?.last_paid)>price?5:0
    const rank=relevance+cheaper+Math.min(7,Math.log2(supplyInfo.depth))
    return [{product,price,previous,personal,local,fallback,rank,key,...supplyInfo}]
  })
  const groups=[...categories].sort(([a],[b])=>(affinity.get(b)??0)-(affinity.get(a)??0)||a.localeCompare(b,"es"))
  known.sort((a,b)=>b.priority-a.priority||a.product.id-b.product.id)
  return {groups,counts,known,low,candidates,pairs,anchors,island}
}

export function guidedSelection(context:Context,pool=guidePool(context)):Idea[] {
  const {profile,catalog,policy,now,lines,skip,limit,smaller,quantities,mode="plan"}=context
  const {candidates,pairs,island}=pool
  const anchors=new Set(pool.anchors)
  const selected:Idea[]=[]
  const pending=lines.slice()
  const typical=typicalSpend(profile)
  const brand=(p:FieldProduct)=>fold(p.name).split(/\s+/)[0]
  while(selected.length<limit) {
    const order=priceOrder(pending,catalog,island,now,policy,simulate)
    const bonus=bonusOpportunity(catalog,order,policy,simulate,island,skip,now)
    let best:Idea|undefined
    for(const item of candidates) {
      const {product,price,step,previous,maximum,target,personal,local,fallback}=item
      if(anchors.has(product.id))continue
      const related=pairs.get(product.id)
      const pair=related&&bestSignal(Array.from(anchors,id=>related.get(id)))
      let signal=personal??pair??local??fallback
      if(!signal)continue
      if(pair&&personal&&mode==="plan") {
        signal=personal.label==="Historial"?pair:{...personal,reason:personal.reason+" · "+pair.reason}
      }
      const affordable=typical?Math.max(step,Math.floor((typical-(order.gross??0))/(price*step))*step):target
      let count=smaller?step:Math.min(target,affordable)
      const manual=quantities[product.id]
      if(!smaller&&bonus?.p.id===product.id&&bonus.count<=maximum&&bonus.count<=affordable&&bonus.count%step===0
          && (!manual||manual===bonus.count)) {
        count=bonus.count
        signal={label:"Mejora el descuento",score:96,reason:bonus.reason}
      }
      if(manual)count=Math.min(maximum,Math.max(1,Math.floor(manual/step))*step)
      // Start with the client's own purchases. Reserve the third slot for
      // a complementary item when we have basket evidence for this offer.
      let score=signal.score+item.rank
      if(mode==="plan"&&selected.length<2&&personal&&!personal.early)score+=100
      if(pair)score+=selected.length===2||lines.length?36:10
      if(mode==="plan"&&selected.length===2&&!personal&&local)score+=24
      if(selected.some(other=>brand(other.product)===brand(product)))score-=45
      if(selected.some(other=>fold(other.product.category||"")===item.key))score-=8
      if(selected.some(other=>other.label===signal.label)&&personal)score-=5
      if(typical&&(order.gross??0)+price*count>typical)score-=22
      if(!selected.length&&context.startWith===product.id)score+=500
      if(!best||score>best.score||score===best.score&&product.id<best.product.id)
        best={...item,...signal,score,count}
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
