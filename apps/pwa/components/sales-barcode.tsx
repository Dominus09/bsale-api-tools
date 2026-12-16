"use client"
import {useState,type ReactNode} from "react"

export function CopyProduct({code,children}:{code?:string|null;children:ReactNode}){
  const barcode=code?.trim()
  const [result,set]=useState("")
  if(!barcode)return <div>{children}<small className="muted">Sin código de barras</small></div>
  async function copy(){
    if(!barcode)return
    try{
      await navigator.clipboard.writeText(barcode)
      set("Copiado · "+barcode)
    }catch{set("manual")}
  }
  return <>
    <button type="button" onClick={copy} style={{display:"block",width:"100%",background:"transparent",color:"inherit",font:"inherit",border:0,padding:0,textAlign:"left",cursor:"pointer"}}>
      {children}
      <small role="status" style={{display:"block",color:"#ffa3b4"}}>{result&&result!=="manual"?result:"Copiar código"}</small>
    </button>
    {result==="manual"&&<label>Mantén pulsado para copiar<input readOnly value={barcode} onFocus={e=>e.target.select()} style={{width:"100%",userSelect:"text"}}/></label>}
  </>
}
