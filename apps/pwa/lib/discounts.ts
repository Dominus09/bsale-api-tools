export type DiscountPolicy={
  boxes:number[];bottles:number[];flour:number[];bonus:number[]
  bonus_label:string;bonus_cap:number;pack_cap:number;seller_cap:number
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
  function line(label:string,count:number,rate:number,preapproved=false){
    const manager=!preapproved&&rate>p.seller_cap
    return {label,count,rate,manager,preapproved,authorized:manager?p.seller_cap:rate}
  }
  const lines=[
    line("Cajas generales",c.boxes,boxes.rate),
    line("Maletas",c.packs,Math.min(p.pack_cap,boxes.rate)),
    line(p.volume_label,c.volume,special?p.volume_rate:boxes.rate,special),
    line("Licores y vinos",c.bottles,bottles.rate),
    line("Harinas",c.flour,flour.rate)
  ].filter(x=>x.count>0)
  return {lines,total,boxes,bottles,flour,special}
}
