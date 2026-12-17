"use client"
import {useRef,useState} from "react"
import type {caseOffers} from "@/lib/sales-field"
import {clp,ProductPhoto} from "./sales-dashboard"

type Offer=NonNullable<ReturnType<typeof caseOffers>>
type Option=Offer["options"][number]
const cases=(n:number)=>n+(n===1?" caja":" cajas")
const delta=(n:number)=>(n<0?"−":"+")+clp(Math.abs(n))
const name=({p}:Option["add"][number])=>[p.name,p.description?.replace(/\s*\(sec\s*\d+\)\s*$/i,"")].filter(Boolean).join(" ")

export function CaseOffer({offer,busy,online,apply}:{offer:Offer;busy:boolean;online:boolean;apply:(option:Option)=>Promise<boolean>}){
  const dialog=useRef<HTMLDialogElement>(null)
  const [shown,show]=useState("")
  const {gap,rate,target,total,options}=offer
  const first=options[0]
  const key=JSON.stringify([total,target,rate,options.map(o=>[o.gross,o.savedOnBasket,o.saving,o.rate,
    o.add.map(a=>[a.p.id,a.cases,a.size,name(a),a.unit,a.box])])])
  return <section className="case-offer" aria-label="Siguiente descuento">
    <div className="sales-line"><span>Próximo descuento</span><b>{rate}% → {first.rate}%</b></div>
    <h2>{cases(gap)} más{first.add.length===1?" de cerveza":" para subir de tramo"}</h2>
    <progress aria-label="Avance al siguiente descuento" value={total} max={target}/>
    <small>{total} de {target} · Solo en productos que participan</small>
    <p>¿Sumamos {first.add.map(a=>cases(a.cases)+" de "+name(a)).join(" y ")}? Ahorras <strong>{clp(first.savedOnBasket)} más</strong> en lo que ya llevas.</p>
    <div className="sales-line"><span>{delta(first.delta)} al pedido</span><b>{clp(first.gross)} total</b></div>
    <button disabled={busy} onClick={()=>{show(key);dialog.current?.showModal()}}>{options.length>1?"Comparar opciones":"Ver oferta"}</button>
    <dialog className="sales-draft case-dialog" ref={dialog} aria-label="Opciones para el cliente">
      <div className="sales-line"><strong>LA QUILLOTANA</strong>
        <button onClick={()=>dialog.current?.close()}>Cerrar</button></div>
      {shown===key?<><h2>De {rate}% a {first.rate}% en los productos participantes</h2>
        <p>Pedido actual · <b>{clp(first.gross-first.delta)}</b> con impuestos</p>
        <div className="case-options">
          {options.map((o,i)=><article key={i}>
            <strong>{o.add.length>1?"Combina dos productos":"Opción "+(i+1)}</strong>
            {o.add.map(a=><div className="case-product" key={a.p.id}>
              <ProductPhoto url={a.p.photo}/>
              <b>{cases(a.cases)} de {name(a)}</b>
              <small>{clp(a.unit)} c/u · {clp(a.box)} por caja de {a.size}</small>
            </div>)}
            <div className="case-summary">
              <small>Ahorras {clp(o.savedOnBasket)} más en el pedido original</small>
              <div className="sales-line"><span>Cambio en el total</span><b>{delta(o.delta)}</b></div>
              <div className="sales-line"><span>Ahorro total</span><b>{clp(o.saving)}</b></div>
              <div className="sales-line"><strong>Nuevo total</strong><strong>{clp(o.gross)}</strong></div>
              <button disabled={busy} onClick={async()=>{if(await apply(o))dialog.current?.close()}}>Sumar {cases(gap)}</button>
            </div>
          </article>)}
        </div>
        <small>{online?"Precios y disponibilidad sujetos a confirmación.":"Sin conexión. Confirma precio y disponibilidad al recuperar señal."} Valores unitarios redondeados. Sin reserva de stock.</small>
      </>:<p role="status">La propuesta cambió. Cierra y revisa las opciones actualizadas.</p>}
    </dialog>
  </section>
}
