import type {ContactData, SalesContact} from "./api"

export const validPhone=(value:string)=>/^[2-9][0-9]{8}$/.test(value)
export function pastedPhone(text:string){
  const compact=text.trim().replace(/[ ()-]/g,"")
  const number=compact.replace(/^\+?56(?=[2-9][0-9]{8}$)/,"")
  return validPhone(number)?number:null
}

export function phoneStatus(data:Pick<ContactData,"phone"|"verified">){
  if(!validPhone(data.phone))return "Sin número"
  return data.verified?"Verificados":"Por verificar"
}

// La copia completa sigue alimentando la navegación de ruta sin conexión.
// Los cambios antiguos conservan exactamente su contenido al reintentar el mismo ticket.
export type QueuedContact={row:SalesContact;ticket:string;phoneOnly?:true}
export function contactPayload({row,phoneOnly}:QueuedContact){
  const {phone,alternate,verified,whatsapp,person,schedule,note}=row.data
  const data=phoneOnly?{phone,alternate,verified,whatsapp,person,schedule,note}:row.data
  return {...data,version:row.version,seller:row.seller}
}
