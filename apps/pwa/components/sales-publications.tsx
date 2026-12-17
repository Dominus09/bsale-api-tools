"use client"
import {DiscountTools} from "./sales-discounts"
import {useEffect,useState} from "react"
import {useField} from "./sales-field-provider"
import {CopyProduct} from "./sales-barcode"
import {ProductPhoto} from "./sales-dashboard"
import {available,santiagoDay,salesWeek} from "@/lib/sales-field"
import {StockBadge} from "./sales-stock"

const dateLabel=(d:string)=>d.split("-").reverse().join("/")
export function Publications({focus=false}:{focus?:boolean}){
  const {publications,pack,refresh}=useField()
  const [now,setNow]=useState(Date.now)
  const [upcoming,setUpcoming]=useState(false)
  useEffect(()=>{
    const sync=()=>setNow(Date.now())
    const timer=setInterval(sync,30000)
    document.addEventListener("visibilitychange",sync)
    return ()=>{clearInterval(timer);document.removeEventListener("visibilitychange",sync)}
  },[])
  const day=santiagoDay(new Date(now))
  const week=salesWeek(day)
  const rows=publications?.strategies.filter(s=>s.ends_on>=day&&(upcoming?s.starts_on>day:s.starts_on<=day))??[]
  return <section className="card" style={{display:"grid",gap:14}}>
    <div className="sales-line"><h2>{focus?"Foco semanal":"Estrategias comerciales"}</h2><button aria-label="Actualizar publicaciones" onClick={refresh}>↻</button></div>
    {!publications?<p role="status">Publicaciones aún no descargadas. Actualiza con conexión.</p>:<>
      <small className="muted">Copia del {dateLabel(publications.date)} · Confirma cambios de vigencia al recuperar señal.</small>
      {focus?<><p>Productos prioritarios de la semana del {dateLabel(week)}.</p>
        {publications.focus.week_start!==week||!publications.focus.items.length?<p className="muted">Sin foco publicado para esta semana.</p>:publications.focus.items.map(item=>{
          const p=pack?.catalog.items.find(x=>x.id===item.id)
          const stock=p?available(p,now):null
          return <article key={item.id} style={{borderTop:"1px solid var(--border)",padding:"12px 0"}}>
            <CopyProduct code={p?.bar_code||item.bar_code}>
              <ProductPhoto url={p?.photo}/><strong>{p?.name||item.name||"Variante "+item.id}</strong>
              <p>{p?.description||item.description}</p><small>{item.reason}</small>
              <StockBadge stock={stock} box={p?.units_per_box}>Consulta precio en Catálogo</StockBadge>
            </CopyProduct>
          </article>
        })}
      </>:<>
        <div className="sales-actions"><button aria-pressed={!upcoming} onClick={()=>setUpcoming(false)}>Vigentes</button><button aria-pressed={upcoming} onClick={()=>setUpcoming(true)}>Próximas</button></div>
        {!rows.length?<p className="muted">No hay estrategias {upcoming?"próximas":"vigentes"}.</p>:rows.map(s=><article key={s.id} style={{border:"1px solid var(--border)",borderRadius:14,padding:14,display:"grid",gap:10}}>
          <div className="sales-line"><strong>{s.title}</strong>{s.highlighted&&<span className="pill">Destacada</span>}</div>
          <small className={upcoming?"muted":"sales-ok"}>{dateLabel(s.starts_on)} al {dateLabel(s.ends_on)}</small>
          {s.policy&&s.policy.volume_enabled&&<p><strong>{s.policy.volume_label}</strong> · {s.policy.volume_rate}% desde {s.policy.volume_min} cajas solo en este formato. Suma al grupo 01.</p>}
          {s.policy&&!upcoming&&(publications.date===day?
            <DiscountTools key={s.id+":"+s.revision+":"+day} action={s} day={day}/>:<small>Actualiza la matriz de hoy para simular.</small>)}
          <details className="sales-detail">
          <summary>{s.flyer?"Ver condiciones y flyer":"Ver condiciones"}</summary>
          {s.flyer&&<><img src={s.flyer} alt={"Flyer de "+s.title} style={{width:"100%",maxHeight:650,objectFit:"contain",borderRadius:10}}/><a className="btn btn-ghost" href={s.flyer} download={"estrategia-"+s.id}>Descargar flyer</a></>}
          <p style={{whiteSpace:"pre-wrap",overflowWrap:"anywhere",margin:0}}>{s.description}</p>
          </details>
        </article>)}
      </>}
    </>}
  </section>
}
