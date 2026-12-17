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
type StockStatus={tone:"available"|"loose"|"empty"|"unknown"|"full";label:string;remaining:number}
// A draft doesn't reserve stock. Subtract only its own line from the BC reference.
export function stockStatus(stock:number|null,box:number|null|undefined,count=0):StockStatus{
  if(stock==null||!Number.isFinite(stock))return {tone:"unknown",label:"Stock por confirmar",remaining:0}
  const total=Math.max(0,Math.floor(stock))
  const remaining=Math.max(0,total-count)
  if(!total)return {tone:"empty",label:"Sin stock en BC",remaining}
  if(count>total){
    const missing=count-total
    return {tone:"empty",label:(missing===1||missing===box?"Falta ":"Faltan ")+units(missing,box),remaining}
  }
  if(!remaining)return {tone:"full",label:"Todo en el pedido",remaining}
  const loose=!!box&&Number.isSafeInteger(box)&&box>remaining
  const amount=units(remaining,box)
  const label=loose?"Solo "+amount+(count?" más":" en BC"):amount+(count?" para agregar":" en BC")
  return {tone:loose?"loose":"available",label,remaining}
}
export function productIndex(items:FieldProduct[]){
  return items.map(item=>({item,text:fold([item.name,item.description,item.category,item.code,item.bar_code].join(" "))}))
}
export function productMatches(index:ReturnType<typeof productIndex>,q:string,island:boolean,net:boolean,now:number){
  const term=fold(q)
  if(!term)return []
  const words=term.split(/\s+/)
  // Rank by BC stock, independent of the draft, so adding a box never moves a button under the seller's finger.
  return index.filter(r=>words.every(w=>r.text.includes(w))).map(({item})=>{
    const stock=available(item,now)
    const amount=currentPrice(item,island,net,now)
    const exact=term===fold(item.bar_code||"")||term===fold(item.code||"")
    return {item,stock,amount,priority:exact?2:amount!=null&&(stock??0)>=1?1:0}
  }).sort((a,b)=>b.priority-a.priority)
}
export type Visit={seller:string;date:string;journey:number;client:number;status:SalesAttentionStatus;at:string}
export function decide(v:Visit,day:SalesToday){
  if(day.date!==v.date||day.seller?.code!==v.seller||day.journey?.id!==v.journey)return "review"
  const client=day.items.find(c=>c.client_bsale_id===v.client)
  if(!client)return "review"
  if(client.attention?.status===v.status)return "confirmed"
  return client.attention||day.legacy_activity||!day.attention_enabled?"review":"send"
}
// A RUT identifies a taxpayer, not necessarily a single store. Keep every
// matching Bsale client and continue to key drafts by client_id.
export function clientSearch(q:string){
  const term=fold(q)
  const prefix=term.replace(/[.\s-]/g,"").toUpperCase()
  const byRut=/^\d{1,8}[0-9K]?$/.test(prefix)
  return (c:SalesPortfolio["items"][number])=>{
    if(!term)return 1
    const rut=byRut?c.rut?.replace(/[.\s-]/g,"").toUpperCase():null
    if(rut===prefix||String(c.client_id)===term)return 2
    return rut?.startsWith(prefix)||fold([c.display_name,c.city,c.client_id].join(" ")).includes(term)?1:0
  }
}
export function localPortfolio(source:SalesPortfolio,mode:string,q:string,offset:number,sort:string){
  if(sort==="drop"&&!source.coverage.comparison_complete)throw Error("Faltan cierres para comparar.")
  const match=clientSearch(q)
  const rows=source.items.filter(c=>(mode==="all"||(mode==="inactive"?
    (c.days_without_purchase??-1)>=source.recovery_days:mode==="no_geo"?c.no_geo===true:mode==="no_phone"?c.no_phone===true:c.last_purchase==null))&&
    match(c))
  const score=(c:typeof rows[number])=>Number((sort==="value"?c.net_history:sort==="drop"?c.decline:c.days_without_purchase)??-Infinity)
  rows.sort((a,b)=>(sort==="city"?(a.city||"").localeCompare(b.city||"","es"):score(b)-score(a))||a.display_name.localeCompare(b.display_name,"es"))
  return {...source,items:rows.slice(offset,offset+100),offset,has_more:rows.length>offset+100}
}

export type DraftLine={id:number;count:number;excluded?:boolean}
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

function labelKey(name:string){
  return words(name).split(" ").filter(t=>t&&t!=="lata").sort().join(" ")
}
function matchesBonus(item:FieldProduct,bonus:ReturnType<typeof format>){
  const text=fold([item.name,item.description].join(" "))
  const packaging=text.match(/\bsec\s*(\d+)/)?.[1]
  return !!bonus.size&&bonus.count>0&&!!bonus.name&&labelKey(item.name)===labelKey(bonus.name)&&
    ml(text)===bonus.size&&(!packaging||Number(packaging)===bonus.count)&&
    !/\b(packs?|maletas?|remates?|ofertas?|promo(?:cion(?:es)?)?|sin (?:descuento|dcto)|combos?|botellas?|retornable|display)\b|\+|[x×]\s*\d+/.test(text+" "+fold(item.category||""))
}
export function bonusFormat(item:FieldProduct,policy:DiscountPolicy){
  if(item.mode){
    if(item.mode!=="boxes"||item.conflict||item.restriction||!item.units_per_box)return false
    return !!item.joker&&!!item.name&&!/\b(ofertas?|remates?|promo(?:cion(?:es)?)?|sin (?:descuento|dcto)|excluid[oa]s?|combo)\b/.test(words([item.name,item.description,item.category].join(" ")))
  }
  const bonus=format(policy.bonus_label)
  return bonus.count===item.units_per_box&&matchesBonus(item,bonus)
}

// Only project a missing case size into the proposal. Do not mutate the field snapshot.
// The seller confirms the package before sharing any discount dependent on it.
export function orderCatalog(source:FieldCatalog,policy:DiscountPolicy|null):FieldCatalog{
  if(!policy)return source
  const bonus=format(policy.bonus_label)
  return {...source,items:source.items.map(p=>{
    if(p.mode||p.units_per_box!=null||!p.description||!bonus.count)return p
    const sec=p.description.match(/\(sec\s*(\d+)\)\s*$/i)?.[1]
    return sec&&Number(sec)===bonus.count&&matchesBonus(p,bonus)?{...p,units_per_box:bonus.count}:p
  })}
}

export function routeDeal(item:FieldProduct,p:DiscountPolicy){
  if(item.mode!=="boxes"||item.restriction||item.conflict)return null
  const deal=item.special??p.actions?.find(a=>a.variant===item.id)
  return deal&&deal.box===item.units_per_box?deal:null
}
export function productLine(item:FieldProduct,p:DiscountPolicy):LineKind|null{
  const category=words(item.category||"")
  const text=fold([item.name,item.description].join(" "))
  const name=words(item.name)
  const title=words(text)
  if(!name||/\b(ofertas?|remates?|promo(?:cion(?:es)?)?|sin (?:descuento|dcto)|excluid[oa]s?|combo)\b/.test(category+" "+title))return null
  if(item.mode){
    if(item.mode==="pending"||item.conflict||item.restriction==="total"||bonusFormat(item,p))return null
    if(item.mode==="sacks")return "boxes"
    if(item.mode!=="boxes")return item.mode
    if(!item.units_per_box)return null
    if(routeDeal(item,p))return "volume"
    return "boxes"
  }
  const bonus=format(p.bonus_label)
  if(!item.mode&&bonus.name&&(title.includes(bonus.name.replace(/\s+lata$/,""))||matchesBonus(item,bonus)))return null
  const beer=/^cervezas?$/.test(category)
  if(!item.mode&&/\b(packs?|maletas?|displays?)\b/.test(title)){
    return beer&&/\b(?:pack|maleta|x)\s*(?:x\s*)?(?:12|18|24)\b/.test(title)?"packs":null
  }
  const size=ml(text)
  const v=format(p.volume_label)
  if(p.volume_enabled&&p.volume_variant&&p.volume_variant===item.id)return item.units_per_box===p.volume_box?"volume":null
  if(!p.volume_variant&&p.volume_enabled&&v.name===name&&v.size&&v.size===size){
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

// Keep recommendations independent of the transaction. A seller must add every line.
export function opportunities(catalog:FieldCatalog,news:SalesPublications|null,profile:SalesClientProfile|null,
  island:boolean,lines:DraftLine[],skip:number[],now:number){
  const day=santiagoDay(new Date(now))
  if(catalog.date!==day)return []
  const focus=new Map<number,string>()
  if(news?.seller===catalog.seller&&news.date===day&&news.focus.week_start===salesWeek(day))
    for(const f of news.focus.items)focus.set(f.id,f.reason)
  const prior=profile?.date===day?profile.habitual:[]
  const history=new Set(prior.map(h=>h.variant_id))
  const categories=new Set(prior.map(h=>fold(h.product_type||"")).filter(Boolean))
  const basket=new Set(lines.map(l=>l.id))
  const matching=new Set(catalog.items.filter(p=>basket.has(p.id)).map(p=>fold(p.category||"")).filter(Boolean))
  const ignored=new Set([...skip,...basket])
  return catalog.items.flatMap(p=>{
    const chosen=focus.has(p.id)
    if(ignored.has(p.id)||(!chosen&&!p.rotation))return []
    const category=fold(p.category||"")
    const affinity=categories.has(category)||matching.has(category)
    const known=history.has(p.id)
    // With no buying signal only a manager's explicit priority can prompt a pitch.
    if(!chosen&&!known&&!affinity)return []
    const stock=available(p,now)
    const value=currentPrice(p,island,false,now)
    if(stock==null||stock<1||!value)return []
    const box=p.units_per_box
    const count=box&&Number.isSafeInteger(box)&&box>1&&stock>=box?box:1
    const match=known?"Ya lo compró":matching.has(category)?"Combina con el pedido":affinity?"Compra esta categoría":"Prioridad de la ruta"
    const movement=p.rotation==="idle"?"Sin ventas en BC en 30 días":p.rotation==="slow"?"Baja rotación en BC":""
    const reason=[chosen?"Foco semanal":null,movement,match].filter(Boolean).join(" · ")
    return [{p,count,stock,value,reason,note:focus.get(p.id),
      rank:(chosen?8:0)+(affinity?4:0)+(p.rotation==="idle"?2:p.rotation?1:0)+(known?0:1)}]
  }).sort((a,b)=>b.rank-a.rank||b.stock/b.count-a.stock/a.count||a.p.id-b.p.id)
}

// A qualifying addition can improve both groups. Only suggest a real
// stocked product when adding it increases the seller-authorized saving.
export function bonusOpportunity(catalog:FieldCatalog,order:ReturnType<typeof priceOrder>,
  policy:DiscountPolicy|null,simulate:typeof import("./discounts").simulate,
  island:boolean,skip:number[],now:number){
  if(!policy||!order.valid||!order.result||order.counts.bonus>=99999||catalog.date!==santiagoDay(new Date(now)))return null
  const {boxes,bottles}=order.result
  const remaining=[boxes.missing,bottles.missing].filter((n):n is number=>n!=null&&n>0&&order.counts.bonus+n<=99999)
  const offer=[...new Set(remaining)].sort((a,b)=>a-b).map(add=>{
    const improved=simulate(policy,{...order.counts,bonus:order.counts.bonus+add})
    const gains=improved.lines.filter(l=>!l.manager&&l.authorized>(order.result?.lines.find(t=>t.kind===l.kind)?.authorized??0))
    return {add,gains}
  }).find(o=>o.gains.length)
  if(!offer)return null
  const ignored=new Set([...skip,...order.rows.map(r=>r.id)])
  const candidates=catalog.items.flatMap(p=>{
    if(ignored.has(p.id)||!bonusFormat(p,policy))return []
    const count=(p.units_per_box??0)*offer.add
    if(!Number.isSafeInteger(count)||count<=0||count>999999)return []
    const stock=available(p,now)
    const value=currentPrice(p,island,false,now)
    if(!value||stock==null||stock<count)return []
    const reason=(offer.add===1?"Una caja mejora":offer.add+" cajas mejoran")+" el descuento · "+offer.gains.map(l=>l.label+" al "+l.authorized+"%").join(" · ")
    return [{p,stock,value,count,reason,note:"Comodín de la estrategia vigente"}]
  })
  return candidates.sort((a,b)=>Number(!!b.p.rotation)-Number(!!a.p.rotation)||b.stock-a.stock)[0]??null
}

export function buyingRhythm(profile:SalesClientProfile){
  if(!profile.coverage.recent_complete)return null
  const dates=[...new Set(profile.recent_purchases
    .filter(d=>[1,6].includes(d.document_type_id))
    .map(d=>Date.parse(d.purchase_date)).filter(t=>t<Date.parse(profile.date)&&Date.parse(profile.date)-t<=30*86400000))]
    .sort((a,b)=>b-a)
  return dates.length>=3?Math.round((dates[0]-dates[dates.length-1])/(dates.length-1)/86400000):null
}

function lineAmount(price:number,count:number,rate:number,eligible:number){
  return Math.round(price*(100*count-rate*eligible)/100)
}

// Keep the group engine authoritative. Count complete cases, individual multipacks
// and eligible bottles separately. Loose units and uncertain formats stay at list.
export function priceOrder(lines:DraftLine[],catalog:FieldCatalog,island:boolean,now:number,
  policy:DiscountPolicy|null,simulate:typeof import("./discounts").simulate,invoiceApproval=false){
  const lookup=new Map(catalog.items.map(p=>[p.id,p]))
  const counts={boxes:0,volume:0,packs:0,bonus:0,bottles:0,flour:0}
  const sameDay=catalog.date===santiagoDay(new Date(now))
  const inputs=lines.map(l=>{
    const p=lookup.get(l.id)
    const gross=p&&sameDay?currentPrice(p,island,false,now):null
    const net=p&&sameDay?currentPrice(p,island,true,now):null
    const stock=p&&sameDay?available(p,now):null
    const warning=!p?"Fuera de catálogo":!gross?"Actualizar precio":stock==null?"Verificar stock":
      stock<l.count?"Solo "+Math.max(stock,0)+" un. en BC":""
    const deal=p&&policy&&!l.excluded?routeDeal(p,policy):null
    const chosen=p&&gross&&policy&&!l.excluded?(bonusFormat(p,policy)?"bonus":productLine(p,policy)):null
    const kind=chosen==="volume"&&deal?"boxes" as const:chosen
    const size=kind==="bottles"||kind==="packs"||p?.mode==="sacks"||p?.mode==="flour"?1:p?.units_per_box
    const factor=size&&Number.isSafeInteger(size)&&size>0?size:0
    const n=kind&&factor&&(kind!=="flour"||p?.mode==="flour")?Math.floor(l.count/factor):0
    if(kind)counts[kind]+=n
    return {...l,p,stock,gross,net,warning,kind,deal:deal&&chosen==="volume"&&n>=deal.minimum?deal:null,eligible:p?.restriction==="volume"?0:n*factor}
  })
  const overflow=Object.values(counts).some(n=>n>99999)
  const result=policy&&!overflow?simulate(policy,counts):null
  // Only the proposed invoice can use an exception. All other previews start at the published seller cap.
  if(result&&invoiceApproval&&policy?.seller_cap===8){
    for(const line of result.lines){
      if(line.manager&&(line.rate===9||line.rate===10)){
        line.authorized=line.rate
        line.manager=false
      }
    }
  }
  const rows=inputs.map(r=>{
    const tier=result?.lines.find(t=>t.kind===r.kind)
    const requested=r.eligible?Math.max(tier?.rate??0,r.deal?.rate??0):0
    const exceptional=r.deal&&requested===r.deal.rate&&requested>10
    const review=!!(r.deal&&requested>8&&!exceptional)
    const rate=r.deal?(review&&!invoiceApproval?8:requested):r.eligible?tier?.authorized??0:0
    const manager=r.deal?review&&!invoiceApproval:!!(tier?.manager&&r.eligible)
    const subtotal=(price:number|null)=>price==null?null:lineAmount(price,r.count,rate,r.eligible)
    const final=subtotal(r.gross)
    const saving=r.gross&&final!=null?Math.round(r.gross*r.count)-final:0
    return {...r,requested,rate,manager,final,subtotalNet:subtotal(r.net),saving}
  })
  const total=(key:"final"|"subtotalNet")=>rows.some(r=>r[key]==null)?null:rows.reduce((sum,r)=>sum+r[key]!,0)
  return {rows,counts,result,overflow,valid:!!rows.length&&!overflow&&!rows.some(r=>r.warning),
    gross:total("final"),net:total("subtotalNet"),saving:rows.reduce((s,r)=>s+r.saving,0)}
}

// A proposal is a projection of the same draft. Never change quantities until the
// seller picks an option, and never count the discount on new goods as money
// saved on the existing basket.
type CaseAddition={p:FieldProduct;cases:number;size:number}
export function caseOffers(catalog:FieldCatalog,order:ReturnType<typeof priceOrder>,
  policy:DiscountPolicy|null,simulate:typeof import("./discounts").simulate,
  island:boolean,skip:number[],now:number,ideas:ReturnType<typeof opportunities>,profile:SalesClientProfile|null){
  if(!policy||!order.valid||!order.result?.total||order.gross==null||catalog.date!==santiagoDay(new Date(now)))return null
  const {total,boxes}=order.result
  const before=order.gross
  // The boost can disappear at the next tier. Look for a real, authorized gain.
  const target=policy.boxes.find(n=>{
    const more=n-total
    if(more<1||more>5||order.counts.boxes+more>99999)return false
    const next=simulate(policy,{...order.counts,boxes:order.counts.boxes+more})
    return next.boxes.rate>boxes.rate&&next.boxes.rate<=policy.seller_cap
  })
  if(!target)return null
  const gap=target-total
  const basket=new Map(order.rows.map(r=>[r.id,r]))
  const ignored=new Set(skip)
  const regular=new Set(profile?.date===catalog.date?profile.habitual.map(r=>r.variant_id):[])
  const priority=new Set(ideas.map(r=>r.p.id))
  function capacity(p:FieldProduct){
    const row=basket.get(p.id)
    const size=p.units_per_box
    if(!size||size<=1||!Number.isSafeInteger(size)||ignored.has(p.id)||row?.excluded)return null
    const sec=p.description?.match(/\bsec\s*(\d+)/i)
    if(sec&&Number(sec[1])!==size)return null
    const stock=available(p,now)
    const count=row?.count??0
    if(stock==null||stock-count<size||!currentPrice(p,island,false,now))return null
    const kind=productLine(p,policy!)
    if(kind!=="boxes"&&kind!=="volume")return null
    return {p,size,cases:Math.floor((Math.min(999999,stock)-count)/size)}
  }
  // Prefer the customer's own format. Limit full repricing to the short list.
  const beers=catalog.items.flatMap(p=>{
    if(!/^cervezas?$/.test(words(p.category||"")))return []
    const option=capacity(p)
    if(!option||option.cases<Math.max(1,gap-1))return []
    const rank=(basket.has(p.id)?8:0)+(regular.has(p.id)?4:0)+(priority.has(p.id)?2:0)+(p.rotation?1:0)
    return [{...option,rank}]
  }).sort((a,b)=>b.rank-a.rank||b.cases-a.cases||a.p.id-b.p.id)
  if(!beers.length)return null
  const lines=order.rows.map(({id,count,excluded})=>({id,count,excluded}))
  const products=order.rows.map(r=>r.p!)
  function project(add:CaseAddition[]){
    const nextLines:DraftLine[]=lines.slice()
    for(const {p,size,cases} of add){
      const index=nextLines.findIndex(l=>l.id===p.id)
      const count=size*cases
      if(index===-1)nextLines.push({id:p.id,count})
      else nextLines[index]={...nextLines[index],count:nextLines[index].count+count}
    }
    const items=[...products,...add.filter(a=>!basket.has(a.p.id)).map(a=>a.p)]
    const priced=priceOrder(nextLines,{...catalog,items},island,now,policy,simulate)
    if(!priced.valid||priced.gross==null||!priced.result||priced.result.total!==target)return null
    const rate=priced.result.boxes.rate
    const byId=new Map(priced.rows.map(r=>[r.id,r]))
    // Don't misquote a separate pallet promotion as a general case discount.
    if(add.some(a=>byId.get(a.p.id)?.rate!==rate))return null
    let savedOnBasket=0
    for(const old of order.rows){
      const updated=byId.get(old.id)!
      if(updated.rate<old.rate)return null
      savedOnBasket+=old.final!-lineAmount(old.gross!,old.count,updated.rate,old.eligible)
    }
    if(savedOnBasket<=0)return null
    return {lines:nextLines,add:add.map(a=>({...a,unit:lineAmount(byId.get(a.p.id)!.gross!,1,rate,1),
      box:lineAmount(byId.get(a.p.id)!.gross!,a.size,rate,a.size)})),
      gross:priced.gross,delta:priced.gross-before,saving:priced.saving,savedOnBasket,rate}
  }
  const direct=beers.filter(b=>b.cases>=gap).slice(0,3)
    .map(b=>project([{...b,cases:gap}])).filter(o=>o!=null)
  const options=direct.slice(0,1)
  if(gap>1){
    for(const idea of ideas){
      const extra=capacity(idea.p)
      if(!extra||extra.cases<1||basket.has(extra.p.id))continue
      const base=beers.find(b=>b.p.id!==extra.p.id)
      if(!base)continue
      const mixed=project([{...base,cases:gap-1},{...extra,cases:1}])
      if(mixed){options.push(mixed);break}
    }
  }
  if(options.length===1&&direct[1])options.push(direct[1])
  return options.length?{total,target,gap,rate:boxes.rate,options}:null
}
