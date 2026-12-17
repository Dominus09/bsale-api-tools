"use client"

import {useEffect,useRef,useState} from "react"
import {Button} from "@/components/ui/button"
import {Card,CardContent,CardHeader,CardTitle} from "@/components/ui/card"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders} from "@/lib/api"

type Info={phone:string;alternate:string;person:string;verified:boolean;whatsapp:string;note:string;schedule:string;lat:number|null;lon:number|null;source_phone?:string}
type Edit={ticket:string;client_id:number;name:string;rut:string|null;seller:string;seller_code:string;created_at:string;before_data:Info;after_data:Info;processed_at:string|null;pending:boolean;latest:boolean}
type Inbox={edits:Edit[];sellers:{codigo:string;nombre:string;total:number;missing:number;no_geo:number;verified:number}[]}
const path="/distribuidora/sales-management/contacts"
const pending=(e:Edit)=>e.latest&&e.pending&&!e.processed_at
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

export function ContactInbox(){
  const [data,set]=useState<Inbox>()
  const [seller,filter]=useState("")
  const [history,toggle]=useState(false)
  const [search,query]=useState("")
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
  const edits=data?.edits??[]
  const match=(s:string)=>s.toLowerCase().replace(/[. -]/g,"")
  const list=edits.filter(e=>(history||pending(e))&&(!seller||seller===e.seller_code)&&
    match([e.name,e.client_id,e.rut,e.after_data.phone].join(" ")).includes(match(search)))
  return <Card>
    <CardHeader><div className="flex flex-wrap items-center justify-between gap-3">
      <CardTitle>Contactos de cartera · {edits.filter(pending).length} pendientes en Bsale</CardTitle>
      <Button variant="outline" size="sm" disabled={busy} onClick={()=>void load()}>Actualizar contactos</Button>
    </div></CardHeader>
    <CardContent className="space-y-4 text-sm">
      {message&&<p role="status">{message}</p>}
      <div className="grid gap-2 md:grid-cols-2 xl:grid-cols-4">
        {data?.sellers.map(s=><button key={s.codigo} aria-pressed={seller===s.codigo}
          className="rounded-xl border p-3 text-left aria-pressed:border-primary aria-pressed:bg-muted"
          onClick={()=>filter(seller===s.codigo?"":s.codigo)}>
          <b>{s.nombre}</b><p>{s.verified} de {s.total} teléfonos confirmados</p>
          <progress className="w-full" max={s.total||1} value={s.verified}/>
          <p>{s.missing} sin número · {s.total-s.verified-s.missing} por verificar</p>
          <p>{s.no_geo} sin ubicación</p>
        </button>)}
      </div>
      <details>
        <summary className="cursor-pointer font-medium">Revisar cambios de clientes</summary>
        <p className="my-3 text-muted-foreground">Copia los cambios a Bsale manualmente y confirma aquí. Las notas y verificaciones se conservan en la ERP.</p>
        <div className="flex flex-wrap items-center gap-2">
          <Button variant={history?"outline":"default"} onClick={()=>toggle(false)}>Pendientes</Button>
          <Button variant={history?"default":"outline"} onClick={()=>toggle(true)}>Historial</Button>
          <input className="rounded-md border bg-background p-2" aria-label="Buscar cambios" placeholder="Cliente, RUT o teléfono" value={search} onChange={e=>query(e.target.value)}/>
          {seller&&<Button variant="outline" onClick={()=>filter("")}>Todos los vendedores</Button>}
          <span>{list.length} registros</span>
        </div>
        {message&&<p role="status">{message}</p>}
        <div className="max-h-[65vh] overflow-auto">
        {list.map(e=>{
          const a=e.after_data,b=e.before_data
          const rows=[
            ["Teléfono",phone(b.phone)||b.source_phone||"",phone(a.phone)],
            ["Alternativo",phone(b.alternate),phone(a.alternate)],
            ["Ubicación",point(b),point(a)],
            ["Contacto",b.person,a.person],["Horario",b.schedule,a.schedule],["Observación",b.note,a.note],
            ["WhatsApp",b.whatsapp==="none"?"":phone(b.whatsapp==="alternate"?b.alternate:b.phone),
              a.whatsapp==="none"?"":phone(a.whatsapp==="alternate"?a.alternate:a.phone)]
          ]
          return <article key={e.ticket} className="my-3 space-y-2 rounded-xl border p-3">
            <div className="flex flex-wrap justify-between gap-2"><strong>{e.name} · {e.rut||e.client_id}</strong>
              <span>{e.processed_at?"Actualizado · "+time(e.processed_at):!e.latest?"Versión anterior":e.pending?"Pendiente en Bsale":"Solo ERP"}</span></div>
            <p>{e.seller} · {time(e.created_at)} · {a.verified?"Teléfono confirmado":"Sin verificar"}</p>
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
            {pending(e)&&<Button size="sm" disabled={busy} onClick={()=>void load(e.ticket)}>Ya actualicé Bsale</Button>}
          </article>
        })}
        </div>
      </details>
    </CardContent>
  </Card>
}
