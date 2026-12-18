export type Touch={day:string;channel:string;status:string;reason:string|null;note:string|null;follow_up:string|null}
export type Case={id:number;name:string;rut:string|null;city:string|null;days:number|null;last:string|null;net:number|null;cadence:number|null;ordered:boolean;uncertain:boolean;contact:Touch|null}
export type Recovery={seller:string;date:string;items:Case[];reached:string[];missed:string[];lost:number}
export const bands=["Por recuperar","4–6 días","7–14 días","15–29 días","30–44 días","Perdidos · 45+","45–59 días","60–89 días","90+ días","Sin historial","OC hoy","Por confirmar"]
export function matches(r:Pick<Case,"days"|"ordered"|"uncertain">,filter:string){
  if(r.ordered)return filter==="OC hoy"
  if(r.days==null)return filter==="Sin historial"
  if(r.uncertain)return filter==="Por confirmar"
  const d=r.days
  if(filter===bands[0])return d>=4
  if(filter===bands[5])return d>=45
  return filter===bands[d>=90?8:d>=60?7:d>=45?6:d>=30?4:d>=15?3:d>=7?2:d>=4?1:-1]
}
export function label(c:Touch|null){
  if(!c)return "Sin gestión registrada"
  const channel=c.channel==="terreno"?"Visita":c.channel==="whatsapp"?"WhatsApp":"Llamada"
  return channel+" · "+(c.status==="done"?"Atendido":"Sin contacto")+" · "+date(c.day)
}
export const date=(s:string|null)=>s?s.slice(0,10).split("-").reverse().join("/"):"Sin registro"
export const normalize=(t:string)=>t.toLowerCase().normalize("NFD").replace(/[\u0300-\u036f.\s-]/g,"")
export const filters=["Toda gestión","Sin gestión","Sin contacto","Sin motivo confirmado","Volver a contactar"]
export function select(rows:Case[],q:string,city:string,state:string,day:string){
  return rows.filter(r=>(!city||city===r.city)&&[r.rut,r.name,r.city].some(v=>normalize(v||"").includes(normalize(q)))&&
    (state===filters[0]||state===filters[1]&&!r.contact||state===filters[2]&&r.contact?.status==="not_done"||
    state===filters[3]&&(!r.contact?.reason||r.contact.status!=="done")||
    state===filters[4]&&r.contact?.follow_up&&r.contact.follow_up<=day))
}
export function priority(r:Case,day:string){
  if(r.contact?.follow_up)return r.contact.follow_up<=day?4:-1
  if(r.contact?.day===day)return 0
  if(r.cadence&&r.days!=null&&r.days<r.cadence)return 1
  return r.days!=null&&r.days>=45?3:2
}
