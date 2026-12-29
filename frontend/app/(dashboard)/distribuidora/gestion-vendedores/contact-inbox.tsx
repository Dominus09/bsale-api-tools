"use client"

import {useEffect,useRef,useState} from "react"
import {Button} from "@/components/ui/button"
import {Card,CardContent,CardHeader,CardTitle} from "@/components/ui/card"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders} from "@/lib/api"

type Info={geo_verified?:boolean;phone:string;alternate:string;person:string;verified:boolean;whatsapp:string;note:string;schedule:string;lat:number|null;lon:number|null;source_phone?:string}
type Queue={pending:boolean;phone_pending?:boolean;geo_pending?:boolean}
type Edit=Queue & {ticket:string;client_id:number;name:string;rut:string|null;seller:string;seller_code:string;created_at:string;before_data:Info;after_data:Info;processed_at:string|null;latest:boolean}
type Client=Queue & {id:number;name:string;city:string|null;rut:string|null;seller:string;updated:string|null;data:Info}
export type Inbox={items:Client[];edits:Edit[];sellers:{codigo:string;nombre:string;total:number;missing:number;verified:number}[]}
type View={view:"phones";openChanges:()=>void}|{view:"changes";openChanges?:never}
const path="/distribuidora/sales-management/contacts"
const pending=(e:Edit)=>e.latest&&e.pending&&!e.processed_at
const phonePending=(e:Queue)=>e.pending && e.phone_pending===true
const phoneVerified=(d:Info)=>!!d.phone && d.verified
const phoneChange=(e:Edit)=>phonePending(e) || (["phone","alternate","verified","whatsapp"] as const)
  .some(k=>e.before_data[k]!==e.after_data[k])
const point=(d:Info)=>d.lat==null?"":d.lat+", "+d.lon
const phone=(n:string)=>n?"+56"+n:""
const time=(s:string)=>new Date(s).toLocaleString("es-CL",{timeZone:"America/Santiago"})
async function request(ticket?:string){
  const response=await fetch(getApiBaseUrl()+path+(ticket?"/"+ticket+"/processed":""),{
    method:ticket?"POST":"GET",headers:getAuthHeaders(),cache:"no-store"})
  const body=await response.json().catch(()=>null)
  if(!response.ok||!body)throw Error(typeof body?.detail==="string"?body.detail:"No se pudo cargar la bandeja.")
  return body
}

function Verification({data,seller}:{data:Inbox;seller:string}){
  const [q,search]=useState("")
  const [status,pick]=useState("Todos")
  const [limit,more]=useState(40)
  const options:Record<string,(c:Client)=>boolean>={
    "Todos":()=>true,
    "Pendientes":c=>!phoneVerified(c.data),
    "Sin número":c=>!c.data.phone,
    "Por verificar":c=>!!c.data.phone&&!c.data.verified,
    "Verificados":c=>phoneVerified(c.data),
    "Por actualizar en Bsale":phonePending
  }
  const norm=(s:string)=>s.normalize("NFD").replace(/[\u0300-\u036f.+ ()-]/g,"").toLowerCase()
  const base=data.items.filter(c=>(!seller||seller===c.seller)&&
    [c.name,c.rut,c.city,c.id,phone(c.data.phone),phone(c.data.alternate),c.data.person].some(v=>norm(String(v??"")).includes(norm(q))))
  const rows=base.filter(options[status])
  const names=new Map(data.sellers.map(s=>[s.codigo,s.nombre]))
  return <section className="space-y-3">
    <h3 className="font-semibold">Verificación por cliente · {names.get(seller)||"Todos los vendedores"}</h3>
    <div className="flex flex-col gap-2 sm:flex-row">
      <input className="min-w-0 rounded-lg border bg-background p-2 sm:flex-1" type="search" aria-label="Buscar cliente" placeholder="Cliente, RUT, teléfono o comuna" value={q} onChange={e=>{search(e.target.value);more(40)}}/>
      <select className="max-w-full rounded-lg border bg-background p-2" aria-label="Estado de verificación" value={status} onChange={e=>{pick(e.target.value);more(40)}}>
        {Object.keys(options).map(k=><option key={k} value={k}>{k} ({base.filter(options[k]).length})</option>)}
      </select>
    </div>
    <p className="text-muted-foreground">{rows.length} clientes · Abre una ficha para ver los datos sincronizados.</p>
    <div className="max-h-[55vh] overflow-auto divide-y" key={q+status}>
      {rows.map((c,i)=>{
        if(i>=limit)return null
        const d=c.data
        return <details key={c.id} className="py-3">
          <summary className="cursor-pointer">
            <strong>{c.name}</strong> · {c.rut||c.id} · {c.city} · {names.get(c.seller)}
            <span className="mt-1 flex flex-wrap gap-x-4 gap-y-1">
              <span className={phoneVerified(d)?"text-emerald-600 dark:text-emerald-400":"text-amber-700 dark:text-amber-400"}>{d.phone?phone(d.phone)+(d.verified?" ✓ Verificado":" · Por verificar"):"Sin número"}</span>
              {phonePending(c)&&<b>Pendiente en Bsale</b>}
            </span>
          </summary>
          <div className="mt-2 space-y-1 break-words rounded-lg bg-muted p-3">
            <p>Última edición · {c.updated?time(c.updated):"Sin cambios registrados"}</p>
            <p>Contacto · {d.person||"Sin informar"} · {d.schedule||"Sin horario"}</p>
            <p>Alternativo · {phone(d.alternate)||"—"} · WhatsApp · {d.whatsapp==="phone"?phone(d.phone):d.whatsapp==="alternate"?phone(d.alternate):"Sin confirmar"}</p>
            <p>{d.note||"Sin observaciones"}</p>
          </div>
        </details>
      })}
      {rows.length>limit&&<Button variant="outline" onClick={()=>more(limit+40)}>Ver más clientes</Button>}
    </div>
  </section>
}

export function ContactInbox(view:View){
  const [data,set]=useState<Inbox>()
  const [message,notify]=useState("")
  const [busy,wait]=useState(false)
  const lock=useRef(false)
  async function load(ticket?:string){
    if(lock.current)return
    if(ticket&&!confirm("¿Ya actualizaste los datos manualmente en Bsale? Esta acción solo registra la revisión."))return
    lock.current=true;wait(true);notify("")
    try{
      if(ticket)await request(ticket)
      set(await request())
      if(ticket)notify("Revisión registrada en ERP.")
    }catch(e){set(undefined);notify(e instanceof Error?e.message:"No se pudo confirmar. Actualiza la bandeja.")}
    finally{lock.current=false;wait(false)}
  }
  useEffect(()=>{void load()},[])
  return <ContactPanel {...view} data={data} busy={busy} message={message} notify={notify} load={load}/>
}

export function ContactPanel({view,openChanges,data,busy,message,notify,load}:View & {
  data?:Inbox;busy:boolean;message:string;notify:(message:string)=>void;load:(ticket?:string)=>Promise<void>
}){
  const [seller,filter]=useState("")
  const [history,toggle]=useState(false)
  const [search,query]=useState("")
  const phones=view==="phones"
  const edits=data?.edits??[]
  const incomplete=phones && edits.some(e=>pending(e)&&e.phone_pending==null)
  const inQueue=(e:Edit)=>pending(e)&&(!phones||phonePending(e))
  const match=(s:string)=>s.toLowerCase().replace(/[.+ ()-]/g,"")
  const list=edits.filter(e=>(history?(!phones||phoneChange(e)):inQueue(e))&&(!seller||seller===e.seller_code)&&
    match([e.name,e.client_id,e.rut,phone(e.after_data.phone),phone(e.after_data.alternate)].join(" ")).includes(match(search)))
  return <Card>
    <CardHeader><div className="flex flex-wrap items-center justify-between gap-3">
      <CardTitle>{phones?"Verificación de teléfonos":"Cambios para Bsale"}
        {!phones&&data&&<> · {edits.filter(pending).length} pendientes</>}
      </CardTitle>
      <Button variant="outline" size="sm" disabled={busy} onClick={()=>void load()}>Actualizar contactos</Button>
    </div></CardHeader>
    <CardContent className="space-y-4 text-sm">
      {message&&<p role="status">{message}</p>}
      {phones&&data&&!data.items&&<p>Actualiza la API para ver la verificación por cliente.</p>}
      {phones&&seller&&<Button variant="outline" onClick={()=>filter("")}>Todos los vendedores</Button>}
      {phones&&<div className="grid gap-2 md:grid-cols-2 xl:grid-cols-4">
        {data?.sellers.map(s=><button key={s.codigo} aria-pressed={seller===s.codigo}
          className="rounded-xl border p-3 text-left aria-pressed:border-primary aria-pressed:bg-muted"
          onClick={()=>filter(seller===s.codigo?"":s.codigo)}>
          <b>{s.nombre}</b><p>{s.verified} de {s.total} teléfonos verificados</p>
          <progress aria-label={"Teléfonos verificados de "+s.nombre} className="h-2 w-full accent-emerald-500" max={s.total||1} value={s.verified}/>
          <p className="mt-1 text-xs text-muted-foreground">{s.missing} sin número · {s.total-s.verified-s.missing} por verificar</p>
        </button>)}
      </div>}
      {phones&&data?.items&&<Verification key={seller} data={data} seller={seller}/>}
      {incomplete&&<Button variant="outline" className="h-auto whitespace-normal" onClick={openChanges}>Revisar pendientes anteriores en Cartera</Button>}
      <details open={!phones}>
        <summary className="cursor-pointer font-medium">{phones?"Revisar teléfonos para Bsale":"Revisar cambios de clientes"}
          {phones&&data&&!incomplete&&<> · {edits.filter(e=>inQueue(e)&&(!seller||seller===e.seller_code)).length} pendientes</>}
        </summary>
        <p className="my-3 text-muted-foreground">Copia los cambios a Bsale manualmente y confirma aquí. Las notas y verificaciones se conservan en el ERP.</p>
        <div className="flex flex-wrap items-center gap-2">
          <Button variant={history?"outline":"default"} onClick={()=>toggle(false)}>Pendientes</Button>
          <Button variant={history?"default":"outline"} onClick={()=>toggle(true)}>Historial</Button>
          {!phones&&<select className="rounded-md border bg-background p-2" aria-label="Vendedor" value={seller} onChange={e=>filter(e.target.value)}>
            <option value="">Todos los vendedores</option>
            {data?.sellers.map(s=><option key={s.codigo} value={s.codigo}>{s.nombre}</option>)}
          </select>}
          <input className="min-w-0 max-w-full rounded-md border bg-background p-2" aria-label="Buscar cambios" placeholder="Cliente, RUT o teléfono" value={search} onChange={e=>query(e.target.value)}/>
          {phones&&seller&&<Button variant="outline" onClick={()=>filter("")}>Todos los vendedores</Button>}
          <span>{list.length} registros</span>
        </div>
        {message&&<p role="status">{message}</p>}
        <div className="max-h-[65vh] overflow-auto">
        {list.map(e=>{
          const a=e.after_data,b=e.before_data
          const rows=[
            ["Teléfono",phone(b.phone)||b.source_phone||"",phone(a.phone)],
            ["Alternativo",phone(b.alternate),phone(a.alternate)],
            ["Teléfono verificado",phoneVerified(b)?"Sí":"No",phoneVerified(a)?"Sí":"No"],
            ...(phones?[]:[
              ["Ubicación",point(b),point(a)],
              ["Ubicación confirmada",b.geo_verified?"Sí":"No",a.geo_verified?"Sí":"No"],
              ["Contacto",b.person,a.person],["Horario",b.schedule,a.schedule],["Observación",b.note,a.note]
            ]),
            ["WhatsApp",b.whatsapp==="none"?"":phone(b.whatsapp==="alternate"?b.alternate:b.phone),
              a.whatsapp==="none"?"":phone(a.whatsapp==="alternate"?a.alternate:a.phone)]
          ]
          return <article key={e.ticket} className="my-3 space-y-2 rounded-xl border p-3">
            <div className="flex flex-wrap justify-between gap-2"><strong>{e.name} · {e.rut||e.client_id}</strong>
              <span>{e.processed_at?"Actualizado · "+time(e.processed_at):!e.latest?"Versión anterior":inQueue(e)?"Pendiente en Bsale":"Solo ERP"}</span></div>
            <p>{e.seller} · {time(e.created_at)} · {phoneVerified(a)?"Teléfono verificado":"Sin verificar"}</p>
            <div className="grid grid-cols-3 gap-2 text-muted-foreground"><span>Campo</span><span>Anterior</span><span>Guardado</span></div>
            {rows.filter(([,old,value])=>old||value).map(([label,old,value])=>
              <div key={label} className="grid grid-cols-3 gap-2 break-words border-t pt-1">
                <span>{label}</span><span className="text-muted-foreground">{old||"—"}</span>
                <span className={old!==value?"font-semibold":""}>{value||"—"} {value&&
                  <button className="text-xs underline" onClick={async()=>{
                    try{await navigator.clipboard.writeText(value);notify(label+" copiado.")}
                    catch{notify("Selecciona el dato y cópialo manualmente.")}
                  }}>Copiar</button>}</span>
              </div>)}
            {/* El POST cierra el ticket completo. En esta pestaña solo se procesan cambios exclusivamente telefónicos. */}
            {inQueue(e)&&(phones&&e.geo_pending!==false
              ? <Button size="sm" variant="outline" onClick={openChanges}>Revisar cambios en Cartera</Button>
              : <Button size="sm" disabled={busy} onClick={()=>void load(e.ticket)}>Ya actualicé Bsale</Button>)}
          </article>
        })}
        </div>
      </details>
    </CardContent>
  </Card>
}
