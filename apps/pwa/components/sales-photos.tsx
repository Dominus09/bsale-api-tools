"use client"
import {useEffect,useMemo,useRef,useState} from "react"
import {useField} from "./sales-field-provider"

const cacheName="lq-product-photos-v1"
export function photoPath(url?:string|null){
  const code=url?.match(/^https:\/\/cat\.quillotana\.cl\/products\/([a-zA-Z0-9_-]{1,80})\.webp$/)?.[1]
  return code?"/product-photo?code="+code:null
}

export function PhotoDownload(){
  const {pack}=useField()
  const urls=useMemo(()=>[...new Set((pack?.catalog.items??[]).map(p=>photoPath(p.photo)).filter((p):p is string=>!!p))],[pack])
  const [status,setStatus]=useState("")
  const [busy,setBusy]=useState(false)
  const job=useRef<AbortController|null>(null)
  useEffect(()=>()=>{job.current?.abort();job.current=null},[])
  async function download(){
    if(job.current){job.current.abort();return}
    if(!navigator.onLine){setStatus("Conéctate para descargar las fotos pendientes.");return}
    const ctrl=new AbortController()
    job.current=ctrl
    setBusy(true)
    let saved=0,index=0,failures=0
    const progress=()=>saved+" de "+urls.length+" fotos guardadas"
    try{
      const cache=await caches.open(cacheName)
      async function worker(){
        while(!ctrl.signal.aborted&&navigator.onLine&&index<urls.length&&failures<10){
          const url=urls[index++]
          const hit=await cache.match(url)
          if(hit&&Date.now()-Date.parse(hit.headers.get("date")||"")<7*86400000){saved++;continue}
          try{
            const res=await fetch(url,{credentials:"omit",signal:ctrl.signal})
            if(!res.ok||res.headers.get("content-type")!=="image/webp")throw Error()
            await cache.put(url,res)
            failures=0
            saved++
          }catch(e){
            if(e instanceof DOMException&&e.name==="QuotaExceededError")throw e
            failures++
            if(hit)saved++
          }
        }
      }
      const timer=setInterval(()=>setStatus(progress()),500)
      try{await Promise.all([worker(),worker(),worker()])}finally{clearInterval(timer)}
      setStatus(saved===urls.length?progress()+" · Listas para usar sin señal":progress()+" · Reanuda para completar")
      window.dispatchEvent(new Event("catalog-photos-ready"))
    }catch{
      ctrl.abort()
      setStatus("Descarga interrumpida. Revisa el espacio disponible y reintenta.")
    }finally{job.current=null;setBusy(false)}
  }
  if(!urls.length)return null
  return <div style={{marginBottom:12}}>
    <button onClick={download}>{busy?"Pausar descarga":"Descargar fotos sin conexión"}</button>
    <small role="status" style={{display:"block",marginTop:6}}>{status||"Usa Wi-Fi y mantén el catálogo abierto. Puedes reanudar la descarga."}</small>
  </div>
}
