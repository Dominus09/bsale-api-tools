"use client"
import {ProductQuote} from "./sales-discounts"
import {PhotoDownload} from "./sales-photos"
import {useState,useEffect,useMemo} from "react"
import {CopyProduct} from "./sales-barcode"
import {SalesIcon} from "./sales-navigation"
import {useField,Preparation} from "./sales-field-provider"
import {available,fold,price,units,isMelinka,santiagoDay} from "@/lib/sales-field"
import {clp,ProductPhoto} from "./sales-dashboard"

export function Catalog(){
  const {pack,client,choose,publications,openOrder}=useField()
  const [selection,pick]=useState<number|null>(null)
  const [q,search]=useState("")
  const [category,filter]=useState("")
  const [all,toggle]=useState(false)
  const [list,layout]=useState(false)
  const [net,basis]=useState(false)
  const [limit,show]=useState(24)
  const [now,clock]=useState(Date.now)
  useEffect(()=>{const id=setInterval(()=>clock(Date.now()),30000);return ()=>clearInterval(id)},[])
  useEffect(()=>show(24),[q,category,all,net,client])
  const clients=useMemo(()=>[...(pack?.portfolio.items??[])].sort((a,b)=>a.display_name.localeCompare(b.display_name,"es")),[pack])
  const day=santiagoDay(new Date(now))
  const strategy=publications?.date===day?publications.strategies.find(s=>s.policy&&s.starts_on<=day&&day<=s.ends_on):null
  const island=!!pack&&isMelinka(pack.catalog,client,clients.find(c=>c.client_id===client)?.city)
  const items=useMemo(()=>pack?.catalog.items.map(p=>{
    const age=now-Date.parse((island?p.island_at:p.route_at)||"")
    return age>=0&&age<86400000?p:{...p,route_price:null,route_net:null,island_price:null,island_net:null}
  })??[],[pack,now,island])
  const expired=!items.some(p=>price(p,island,net)!=null)
  const index=useMemo(()=>items.map(p=>({p,text:fold([p.name,p.description,p.category,p.code,p.bar_code].join(" "))})),[items])
  const categories=useMemo(()=>Array.from(new Set(index.map(({p})=>p.category||"Otros"))).sort(),[index])
  const stale=!!pack&&now-pack.at>=7200000
  const includeAll=all||stale||expired
  const tokens=fold(q).split(/\s+/)
  const rows=index.filter(({p,text})=>(!category||category===(p.category||"Otros"))&&tokens.every(t=>text.includes(t)))
    .map(({p})=>({p,qty:available(p,now),value:price(p,island,net)}))
    .filter(r=>includeAll||((r.qty??0)>0&&r.value!=null))
    .sort((a,b)=>Number((b.qty??0)>0&&!!b.value)-Number((a.qty??0)>0&&!!a.value))
  return <section className="shop">
    <div className="sales-line"><h2>Catálogo</h2><button onClick={()=>layout(!list)}>{list?"Ver vitrina":"Ver lista"}</button></div>
    <Preparation/><PhotoDownload/>
    {strategy&&selection!=null&&<ProductQuote key={[strategy.id,strategy.revision,day].join(":")} action={strategy} day={day}
      productId={selection} net={net} clientId={client} dismiss={()=>pick(null)}/>}
    {pack&&<>
      <select aria-label="Cliente para cotizar" value={client} onChange={e=>choose(Number(e.target.value))}>
        <option value={0}>Sin cliente · Ruta Facturas</option>
        {clients.map(c=><option key={c.client_id} value={c.client_id}>{c.display_name} · {c.city} · {c.client_id}</option>)}
      </select>
      <div className="sales-line"><strong>{island?"Melinka":"Ruta Facturas"} · BC</strong>
        <div className="sales-actions">{[false,true].map(b=><button key={String(b)} aria-pressed={net===b} onClick={()=>basis(b)}>{b?"Neto":"Bruto"}</button>)}</div>
      </div>
      <div className="shop-tools">
        <input type="search" aria-label="Buscar producto" placeholder="Producto, formato o código" value={q} onChange={e=>search(e.target.value)}/>
        <div><select aria-label="Categoría" value={category} onChange={e=>filter(e.target.value)}>
          <option value="">Categorías</option>{categories.map(c=><option key={c}>{c}</option>)}</select>
          <button disabled={stale||expired} aria-pressed={!includeAll} onClick={()=>toggle(!all)}>{includeAll?"Todos":"Con stock y precio"}</button></div>
      </div>
      <p className="muted" role="status">{rows.length.toLocaleString("es-CL")} resultados · Stock de referencia</p>
      {expired?<p className="field-notice">Precios por confirmar en Bsale. Puedes copiar los códigos.</p>:null}
      {stale&&<p className="field-notice">Stock vencido. Mostramos todas las variantes. Actualiza al recuperar señal.</p>}
      {!rows.length&&<button onClick={()=>{toggle(true);filter("");search("")}}>Ver todo el catálogo</button>}
      <div className={"products"+(list?" compact":"")}>
        {rows.slice(0,limit).map(({p,value,qty})=><article key={p.id}>
          <CopyProduct code={p.bar_code}>
          <div className="shot"><SalesIcon id="catalog"/><ProductPhoto url={p.photo}/></div>
          <div className="sku">
            <small className="muted">{p.category}</small>
            <strong>{p.name}</strong>
            <small>{p.description}</small>
            <b>{value!=null?clp(value):"Precio por confirmar"}{value!=null&&<small> por un.</small>}</b>
            {!!p.units_per_box&&p.units_per_box>1&&<small>Caja × {p.units_per_box}{value!=null?" · "+clp(value*p.units_per_box):""}</small>}
            <small className={qty!=null&&qty>0?"sales-ok":"muted"}>{qty==null?"Stock por confirmar":qty<=0?"Agotado":units(qty,p.units_per_box)}</small>
          </div>
          </CopyProduct>
          <div className="sku">
            {strategy&&value!=null&&<button className="offer-quote" onClick={()=>pick(p.id)}>Cotizar</button>}
            {!!client&&<button className="offer-quote" onClick={()=>openOrder(client,p.id)}>Ver en pedido</button>}
            <details><summary>Detalle</summary><small>{p.bar_code||p.code} · ID {p.id}</small>
              {qty!=null&&<small>{qty.toLocaleString("es-CL")} un. en BC</small>}
              {value!=null&&<small>Precio al {new Date((island?p.island_at:p.route_at)!).toLocaleString("es-CL",{timeZone:"America/Santiago"})}</small>}
              {p.api_fetched_at&&<small>Stock al {new Date(p.api_fetched_at).toLocaleString("es-CL",{timeZone:"America/Santiago"})}</small>}
            </details>
          </div>
        </article>)}
      </div>
      {limit<rows.length&&<button style={{width:"100%",marginTop:12}} onClick={()=>show(n=>n+24)}>Ver más · {limit} de {rows.length}</button>}
    </>}
  </section>
}
