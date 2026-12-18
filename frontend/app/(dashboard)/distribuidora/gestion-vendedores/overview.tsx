"use client"
import {useEffect,useState} from "react"
import {RecoveryDialog} from "./recovery"
import {Card} from "@/components/ui/card"
import {getApiBaseUrl} from "@/lib/api-base"
import {getAuthHeaders} from "@/lib/api"

type Stats={net:number|null;customers:number;orders:number}
type Report={date:string;cut:string;totals:Stats;items:(Stats&{code:string;last_order?:string|null})[];excluded:number;complete:boolean;trend:number[];previous:number[]}
type Seller={code:string;name:string;planned:number;attention_progress?:{pending:number}|null}
const money=(n:number|null)=>n==null?"Incompleto":"$"+Math.round(n).toLocaleString("es-CL")
const tab=(on:boolean)=>"rounded-lg px-3 py-2 text-xs font-semibold "+(on?"bg-rose-100 text-rose-900 dark:bg-rose-950 dark:text-rose-200":"hover:bg-muted text-muted-foreground")
async function read<T,>(path:string,signal:AbortSignal):Promise<T>{
  const r=await fetch(getApiBaseUrl()+"/distribuidora/sales-management/"+path,{signal,headers:getAuthHeaders(),cache:"no-store"})
  if(!r.ok)throw Error()
  return r.json()
}
function Chart({data,week,sellers}:{data:Report;week:boolean;sellers:Seller[]}){
  const {trend,previous}=data
  if(!trend.length||data.totals.net==null){
    const byNet=data.totals.net!=null
    const max=Math.max(1,...data.items.map(r=>byNet?r.net??0:r.orders))
    return <div className="space-y-3"><p className="text-xs">Faltan horas o montos fiables para mostrar la curva.</p>
      {data.items.map(row=><div key={row.code}><div className="flex justify-between"><span>{sellers.find(s=>s.code===row.code)?.name||row.code}</span><strong>{byNet?money(row.net):row.orders+" OC"}</strong></div>
      <div className="mt-1 h-3 rounded bg-rose-600" style={{width:100*(byNet?row.net??0:row.orders)/max+"%"}}/></div>)}</div>
  }
  const start=week?0:Math.max(0,trend.findIndex((v,i)=>v||previous[i])-1)
  const max=Math.max(1,...trend,...previous)
  const x=(i:number)=>54+365*(i-start)/Math.max(1,trend.length-1-start)
  const y=(v:number)=>176-145*v/max
  const points=(a:number[])=>a.slice(start).map((v,i)=>x(i+start)+","+y(v)).join(" ")
  const old=previous[previous.length-1]
  const change=old?(data.totals.net/old-1)*100:null
  return <>
    <div className="flex gap-4 text-xs"><b className="text-rose-600">━ {week?"Esta semana":"Hoy"}</b>{!!previous.length&&<span>┄ {week?"Semana anterior":"Hace 7 días"}</span>}</div>
    <svg viewBox="0 0 440 205" role="img" aria-label="Neto acumulado en millones de pesos" className="block w-full shrink-0 text-muted-foreground" style={{aspectRatio:"440 / 205"}}>
      {[0,.25,.5,.75,1].map(t=><g key={t}><path d={"M54 "+y(max*t)+"H419"} stroke="currentColor" opacity=".15"/><text x="48" y={y(max*t)+4} fontSize="11" textAnchor="end" fill="currentColor">{(max*t/1e6).toLocaleString("es-CL",{maximumFractionDigits:2})}</text></g>)}
      <polygon points={"54,176 "+points(trend)+" "+x(trend.length-1)+",176"} fill="#be123c" opacity=".07"/>
      {!!previous.length&&<polyline points={points(previous)} fill="none" stroke="#94a3b8" strokeWidth="2" strokeDasharray="5 5"/>}
      <polyline points={points(trend)} fill="none" stroke="#be123c" strokeWidth="3"/>
      {trend.map((v,i)=>i>=start&&<g key={i}><circle cx={x(i)} cy={y(v)} r="4" fill="#be123c" stroke="white"><title>{money(v)}</title></circle>
        {(i-start)%Math.ceil((trend.length-start)/7)===0&&<text x={x(i)} y="197" fontSize="11" textAnchor="middle" fill="currentColor">{week?["Lun","Mar","Mié","Jue","Vie","Sáb","Dom"][i]:i+" h"}</text>}</g>)}
    </svg>
    <p className="text-xs text-muted-foreground">{change==null?"Sin base comparable al mismo corte":<><b className={change>=0?"text-emerald-600":"text-rose-600"}>{change>0?"+":""}{change.toFixed(1)}%</b> al mismo corte de hace 7 días</>}</p>
  </>
}
export function Overview({sellers,open}:{sellers:Seller[];open:(v:string)=>void}){
  const [week,setWeek]=useState(false),[metric,rank]=useState<keyof Stats>("net")
  const [data,set]=useState<Report>(),[error,fail]=useState(false),[detail,show]=useState("")
  const [counts,count]=useState({discounts:"…",contacts:"…"})
  useEffect(()=>{
    set(undefined);fail(false)
    let ctrl:AbortController|undefined
    function refresh(){
      if(document.hidden)return
      ctrl?.abort()
      ctrl=new AbortController()
      const {signal}=ctrl
      read<Report>("orders?period="+(week?"week":"day"),signal).then(r=>{
        if(!r.totals)throw Error()
        if(!signal.aborted){set(r);fail(false)}
      }).catch(()=>{if(!signal.aborted){fail(true);set(undefined)}})
      read<{items:{status:string}[]}>("discount-requests",signal).then(r=>String(r.items.filter(x=>x.status==="pending").length)).catch(()=>"—").then(discounts=>{if(!signal.aborted)count(c=>({...c,discounts}))})
      read<{edits:{latest:boolean;pending:boolean;processed_at:string|null}[]}>("contacts",signal).then(r=>String(r.edits.filter(x=>x.latest&&x.pending&&!x.processed_at).length)).catch(()=>"—").then(contacts=>{if(!signal.aborted)count(c=>({...c,contacts}))})
    }
    refresh()
    const timer=setInterval(refresh,60000)
    document.addEventListener("visibilitychange",refresh)
    return ()=>{ctrl?.abort();clearInterval(timer);document.removeEventListener("visibilitychange",refresh)}
  },[week])
  const rows=[...data?.items??[]].sort((a,b)=>(b[metric]??-1)-(a[metric]??-1))
  const t=data?.totals
  const planned=sellers.reduce((n,s)=>n+s.planned,0)
  const done=sellers.every(s=>s.attention_progress)?planned-sellers.reduce((n,s)=>n+s.attention_progress!.pending,0):"—"
  return <div className="space-y-4 text-sm">
    <div className="flex items-center justify-between flex-wrap"><div><button className={tab(!week)} onClick={()=>setWeek(false)}>Hoy</button><button className={tab(week)} onClick={()=>setWeek(true)}>Esta semana</button></div><small>OC activas · {data?.cut} · Hora de Chile</small></div>
    {data&&t?<><Card className="grid grid-cols-2 gap-4 p-5 lg:grid-cols-4">
      {[["Neto en pedidos",money(t.net)],["Clientes únicos con OC",t.customers],["Órdenes de compra",t.orders],["Neto por pedido",t.orders?money(t.net==null?null:t.net/t.orders):"—"]].map(([label,value],i)=><div key={label}><div className="text-xs text-muted-foreground">{label}</div><b className={"block mt-2 text-lg lg:text-2xl tabular-nums "+(!i?"text-rose-600":"")}>{value}</b></div>)}
    </Card>
    <div className="grid gap-4 lg:grid-cols-2">
      <Card className="p-5 gap-3"><h2 className="font-semibold">{data.trend.length&&t.net!=null?"Neto acumulado · millones de pesos":t.net!=null?"Neto por vendedor":"Órdenes de compra"}</h2><Chart data={data} week={week} sellers={sellers}/></Card>
      <Card className="p-5 gap-3"><div className="flex items-center flex-wrap justify-between"><h2 className="font-semibold">Ranking de vendedores</h2><div>{(["net","customers","orders"] as const).map((k,i)=><button key={k} className={tab(metric===k)} onClick={()=>rank(k)}>{["Neto","Clientes","OC"][i]}</button>)}</div></div>
        {rows.map((r,i)=><button className="text-left py-2" key={r.code} aria-expanded={detail===r.code} onClick={()=>show(detail===r.code?"":r.code)}>
          <span className="flex items-baseline justify-between gap-2">
            <span className="flex min-w-0 flex-wrap items-baseline gap-x-3 gap-y-1">
              <strong>{i+1}. {sellers.find(s=>s.code===r.code)?.name||r.code}</strong>
              <span className="text-xs text-muted-foreground tabular-nums">
                {!r.orders?"Sin OC":r.last_order?"Última OC "+r.last_order:"Hora sin confirmar"}
              </span>
            </span>
            <b className="shrink-0">{metric==="net"?money(r.net):r[metric]}</b>
          </span>
          <span className="block mt-2 h-2 rounded-full bg-muted"><span className={"block rounded-full h-2 "+(i?"bg-rose-300":"bg-rose-700")} style={{width:100*(r[metric]??0)/(rows[0][metric]||1)+"%"}}/></span>
          {detail===r.code&&<span className="block mt-2 text-xs">{r.orders} OC · {r.customers} clientes · {money(r.net)} neto</span>}
        </button>)}
        <small>Selecciona un vendedor para revisar clientes perdidos y gestiones.</small>
        {detail&&rows.filter(r=>r.code===detail).map(r=><RecoveryDialog key={r.code} code={detail} sellers={sellers} close={()=>show("")} summary={(week?"Esta semana":"Hoy")+" · "+r.orders+" OC · "+r.customers+" clientes · "+money(r.net)+" neto"}/>)}
      </Card>
    </div>
    <p className="text-xs text-muted-foreground">Pedidos sincronizados, sujetos a cambios. {data.excluded} OC sin atribución al equipo. {!data.complete&&"Faltan horas de emisión para comparar."}</p>
    </>:<p role="status">{error?"No se pudieron consultar las órdenes. Revisa la API y actualiza.":"Consultando órdenes…"}</p>}
    <Card className="grid gap-2 p-3 sm:grid-cols-3">
      {[[counts.discounts+" descuentos","Revisar solicitudes","Pendientes"],[counts.contacts+" contactos","Actualizar en Bsale","Cambios"],[done+" de "+planned+" gestiones","Ver ruta de hoy","Equipo y rutas"]].map(([title,label,dest])=><button key={dest} className="text-left rounded-lg p-3 hover:bg-muted" onClick={()=>open(dest)}><strong>{title}</strong><div className="text-xs text-muted-foreground">{label} →</div></button>)}
    </Card>
  </div>
}
