export type DiscountPolicy={
  actions?:{variant:number;label:string;box:number;rate:number;minimum:number}[]
  boxes:number[];bottles:number[];flour:number[];bonus:number[]
  bonus_label:string;bonus_cap:number;pack_cap:number;seller_cap:number
  volume_variant?:number;volume_box?:number
  volume_label:string;volume_min:number;volume_rate:number;volume_enabled:boolean
  recovery_days:number;recovery_rate:number;recovery_enabled:boolean
}
export const emptyCounts={boxes:0,packs:0,volume:0,bottles:0,flour:0,bonus:0}
export type Counts=typeof emptyCounts

// Disjoint inputs avoid counting the same case in multiple buckets.
export function simulate(p:DiscountPolicy,c:Counts){
  if(Object.values(c).some(n=>!Number.isSafeInteger(n)||n<0||n>99999))throw Error("Cantidad inválida")
  const total=c.boxes+c.packs+c.volume
  function tier(n:number,limits:number[],boost:boolean){
    const base=limits.filter(min=>n>=min).length
    const need=boost&&base>0?p.bonus[base-1]:undefined
    const raised=need!=null&&c.bonus>=need
    return {base,rate:base+Number(raised),raised,
      next:limits[base]!=null?limits[base]-n:null,
      missing:need!=null&&!raised?need-c.bonus:null}
  }
  const boxes=tier(total,p.boxes,true)
  const bottles=tier(c.bottles,p.bottles,true)
  const flour=tier(c.flour,p.flour,false)
  const special=p.volume_enabled&&c.volume>=p.volume_min
  function line(kind:LineKind,label:string,count:number,rate:number,preapproved=false){
    preapproved=preapproved&&rate!==9&&rate!==10
    const manager=!preapproved&&rate>Math.min(p.seller_cap,8)
    return {kind,label,count,rate,manager,preapproved,authorized:manager?Math.min(p.seller_cap,8):rate}
  }
  const lines=[
    line("boxes","Cajas generales",c.boxes,boxes.rate),
    line("packs","Maletas",c.packs,Math.min(8,p.pack_cap,boxes.rate)),
    line("volume",p.volume_label,c.volume,special?Math.max(p.volume_rate,boxes.rate):boxes.rate,special&&p.volume_rate>=boxes.rate),
    line("bottles","Licores y vinos",c.bottles,bottles.rate),
    line("flour","Harinas",c.flour,flour.rate)
  ].filter(x=>x.count>0)
  return {lines,total,boxes,bottles,flour,special}
}

export type LineKind=Exclude<keyof Counts,"bonus">
export type Group="boxes"|"bottles"|"flour"
export const groupFor=(kind:LineKind):Group=>kind==="packs"||kind==="volume"?"boxes":kind

// Preserve the unrounded unit price until the full presentation has been priced.
export function quoteAmounts(value:number,size:number|null,rate:number){
  if(!Number.isFinite(value)||value<=0||!Number.isInteger(rate)||rate<0||rate>=100)throw Error("Precio o descuento inválido")
  function amount(n:number){
    const list=Math.round(value*n)
    const final=Math.round(value*n*(100-rate)/100)
    return {list,final,saving:list-final}
  }
  return {unit:amount(1),box:size&&Number.isSafeInteger(size)&&size>1?amount(size):null}
}

// Quantities belong to the mix. Never multiply a SKU price by a group's total.
export function quoteTerms(p:DiscountPolicy,c:Counts,kind:LineKind){
  const result=simulate(p,c)
  const line=result.lines.find(item=>item.kind===kind)
  const rate=line?.authorized??0
  const group=groupFor(kind)
  const tier=result[group]
  const thresholds=p[group]
  const cap=kind==="packs"?Math.min(8,p.pack_cap):thresholds.length
  const current=group==="boxes"?result.total:c[group]
  const levels=thresholds.slice(0,cap).map((min,i)=>({
    min,rate:i+1,manager:i+1>Math.min(8,p.seller_cap),special:false
  }))
  const special=kind==="volume"&&p.volume_enabled
  if(special)levels.push({min:p.volume_min,rate:p.volume_rate,manager:p.volume_rate===9||p.volume_rate===10,special:true})
  // Re-run the real policy for each suggestion. A boost can disappear at a new tier.
  function option(key:keyof Counts,add:number){
    if(!line||add<=0||c[key]+add>99999)return null
    const counts={...c,[key]:c[key]+add}
    const target=simulate(p,counts).lines.find(item=>item.kind===kind)
    return target&&target.authorized>rate&&!target.manager?{counts,add,rate:target.authorized}:null
  }
  const bonus=tier.missing!=null?option("bonus",tier.missing):null
  const next=levels.filter(l=>!l.manager&&l.rate>rate)
    .map(l=>option(kind,l.min-(l.special?c.volume:current)))
    .filter(o=>o!=null).sort((a,b)=>a.add-b.add)[0]??null
  const withoutBonus=tier.raised&&line?
    simulate(p,{...c,bonus:0}).lines.find(item=>item.kind===kind)?.authorized:undefined
  return {line,rate,levels,bonus,next,withoutBonus}
}
