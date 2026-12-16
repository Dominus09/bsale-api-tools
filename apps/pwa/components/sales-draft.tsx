"use client"
import {useEffect,useMemo,useRef,useState} from "react"
import type {FieldProduct,SalesPortfolioClient} from "@/lib/api"
import {draftSummary,price,units} from "@/lib/sales-field"
import {localDraft,sameLogin,type Draft,type Login} from "@/lib/sales-storage"
import {clp} from "./sales-dashboard"

export function useOrderDraft(login:Login|null,seller:string,customer:SalesPortfolioClient|undefined,
  items:FieldProduct[],island:boolean,net:boolean,now:number){
  const id=customer?.client_id
  const scope=JSON.stringify([login?.key,seller,id])
  const [data,set]=useState<{scope:string;draft:Draft}>()
  const [issue,error]=useState("")
  const [reload,retry]=useState(0)
  const [editing,edit]=useState<number>()
  const [count,type]=useState("1")
  const [saving,busy]=useState(false)
  const [copied,notice]=useState("")
  const dialog=useRef<HTMLDialogElement>(null)
  useEffect(()=>{
    let current=true
    dialog.current?.close()
    set(undefined);edit(undefined);error("");notice("")
    if(login&&seller&&id){
      localDraft(login,seller,id).then(draft=>{
        if(current&&sameLogin(login))set({scope,draft})
      }).catch(()=>{if(current)error("No pudimos abrir el borrador de este dispositivo.")})
    }
    return ()=>{current=false}
  },[scope,reload])
  const draft=data?.scope===scope?data.draft:undefined
  const {rows,total}=useMemo(()=>draftSummary(draft?.lines??[],items,island,net,now),[draft,items,island,net,now])
  if(!id||!login||!customer)return {bar:<small className="muted">Elige un cliente para preparar un borrador.</small>,action:(_p:FieldProduct)=>null}
  const heading=customer.display_name+" · "+(island?"Melinka":"Ruta/Web")+" · "+(net?"Neto":"Bruto")
  const status=issue&&<p role="alert" className="field-notice">{issue} <button onClick={()=>retry(n=>n+1)}>Recargar borrador</button></p>
  const amount=total==null?"Por confirmar":clp(total)
  const product=editing?items.find(item=>item.id===editing):undefined
  const box=product?.units_per_box??0
  const qty=Number(count)
  const valid=Number.isSafeInteger(qty)&&qty>=1&&qty<=999999
  const unit=product?price(product,island,net):null
  function open(p?:FieldProduct){
    edit(p?.id)
    type(String(rows.find(row=>row.id===p?.id)?.count??""))
    notice("")
    if(!dialog.current?.open)dialog.current?.showModal()
  }
  async function write(lines:Draft["lines"]){
    if(!id||!login||!draft||saving||issue)return
    busy(true)
    try{
      const result=await localDraft(login,seller,id,{rev:draft.rev,lines})
      if(!sameLogin(login))return
      set({scope,draft:result})
      edit(undefined);notice("")
      if(!result.lines.length)dialog.current?.close()
    }catch{error("Cambio sin guardar. Verifica el espacio o si editaste en otra pestaña.")}
    finally{busy(false)}
  }
  async function copy(){
    const text=["Borrador · "+heading,...rows.map(r=>
      [r.p?.name,r.p?.description,"#"+(r.p?.bar_code||r.p?.code||r.id),r.count+" un.",
       r.subtotal==null?"Precio por confirmar":clp(r.subtotal),r.warning].filter(Boolean).join(" · ")),
      "Total estimado · "+amount,"Sujeto a confirmación de precios y stock. Sin reserva ni emisión de OC."].join("\n")
    try{await navigator.clipboard.writeText(text);notice("Resumen copiado")}
    catch{notice("No se pudo copiar. Revisa el permiso del portapapeles.")}
  }
  return {
    bar:<>
      {issue?status:<button className="draft-open" disabled={!draft} onClick={()=>open()}>
        <svg width="21" height="21" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" aria-hidden="true"><path d="M2 4h3l3 12h11l3-9H6M12 2v9m-4-4 4 4 4-4"/><circle cx="9" cy="20" r="1"/><circle cx="18" cy="20" r="1"/></svg>
        <span>Borrador · {rows.length}</span><b>{amount}</b>
      </button>}
      <dialog className="sales-draft" ref={dialog} aria-label="Borrador del pedido" onCancel={e=>{if(saving)e.preventDefault()}}>
        <div className="sales-line"><h2>{editing?"Cantidad":"Borrador del pedido"}</h2>
          <button disabled={saving} onClick={()=>dialog.current?.close()}>Cerrar</button></div>
        <p>{heading}</p>
        {status}
        {editing&&product?<form onSubmit={e=>{
          e.preventDefault()
          if(!valid||!draft)return
          const lines=draft.lines.filter(l=>l.id!==editing)
          void write([...lines,{id:editing,count:qty}])
        }}>
          <strong>{product.name} · {product.description}</strong>
          <label>Unidades<input autoComplete="off" inputMode="numeric" maxLength={6} value={count}
            onChange={e=>{if(/^\d{0,6}$/.test(e.target.value))type(e.target.value)}}/></label>
          <div className="sales-actions">
            <button type="button" disabled={qty<=0} onClick={()=>type(qty===1?"":String(qty-1))}>− 1</button>
            <button type="button" disabled={qty>=999999} onClick={()=>type(String(qty+1))}>+ 1</button>
            {box>1&&Number.isInteger(box)&&<button type="button" disabled={qty+box>999999} onClick={()=>type(String(qty+box))}>+ Caja × {box}</button>}
          </div>
          <div className="sales-line"><span>{valid?units(qty,box):"Ingresa unidades"}</span>
            <b>{valid&&unit!=null?clp(unit*qty):"Por confirmar"}</b></div>
          <button className="btn-primary" disabled={!valid||saving||!!issue}>Guardar en borrador</button>
        </form>:<>
          <small className="muted">Solo en este equipo. Los importes se recalculan con el catálogo descargado. Confirma precio y stock antes de pasar el pedido.</small>
          {!rows.length&&<p>Agrega productos desde el catálogo.</p>}
          {rows.map(r=><article key={r.id}>
            <strong>{r.p?r.p.name+" · "+r.p.description:"Variante "+r.id}</strong>
            <small className="muted">#{r.p?.bar_code||r.p?.code||r.id} · {r.count} un. {r.value!=null&&"× "+clp(r.value)}</small>
            <div className="sales-line"><span>{units(r.count,r.p?.units_per_box)}</span><b>{r.subtotal==null?"Precio por confirmar":clp(r.subtotal)}</b></div>
            {r.warning&&<small className="field-notice">{r.warning}</small>}
            <div className="sales-actions">
              {r.p&&<button disabled={saving} onClick={()=>open(r.p)}>Editar</button>}
              <button disabled={saving||!!issue} onClick={()=>{if(confirm("¿Quitar esta variante del borrador?"))void write(draft!.lines.filter(l=>l.id!==r.id))}}>Quitar</button>
            </div>
          </article>)}
          <div className="sales-line"><strong>Total estimado</strong><b>{amount}</b></div>
          <small>Sin reserva de stock ni envío a Bsale.</small>
          {!!rows.length&&<div className="sales-actions">
            <button disabled={saving||!!issue} className="btn-primary" onClick={copy}>Copiar resumen</button>
            <button disabled={saving||!!issue} onClick={()=>{if(confirm("¿Vaciar el borrador de "+heading+"?"))void write([])}}>Vaciar</button>
          </div>}
          <small role="status">{copied}</small>
        </>}
      </dialog>
    </>,
    action:(p:FieldProduct)=>{
      const line=rows.find(r=>r.id===p.id)
      return <button disabled={!draft||!!issue||saving} className={line?"btn-primary":""} onClick={()=>open(p)}>{line?line.count+" un. · Editar":"+ Agregar"}</button>
    }
  }
}
