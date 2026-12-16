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
  // Scope of the last BC stock snapshot, independent of category and search.
  const urls=useMemo(()=>[...new Set((pack?.catalog.items??[])
    .filter(p=>(p.available??0)>0)
    .map(p=>photoPath(p.photo)).filter((p):p is string=>!!p))],[pack])
  const [status,setStatus]=useState("")
  const [statusScope,setStatusScope]=useState("")
  const scope=urls.join("|")
  const [savedCount,setSavedCount]=useState(0)
  const [busy,setBusy]=useState(false)
  const job=useRef<AbortController|null>(null)
  useEffect(()=>()=>{job.current?.abort();job.current=null},[])
  useEffect(()=>{
    if(busy)return
    let active=true
    async function count(){
      try{
        const cache=await caches.open(cacheName)
        const keys=new Set((await cache.keys()).map(r=>r.url))
        if(active)setSavedCount(urls.filter(url=>keys.has(new URL(url,location.origin).href)).length)
      }catch{if(active)setSavedCount(0)}
    }
    void count()
    return ()=>{active=false}
  },[urls,busy])
  async function download(){
    if(job.current){job.current.abort();return}
    setStatusScope(scope)
    if(!navigator.onLine){setStatus("Conéctate para descargar las fotos pendientes.");return}
    const ctrl=new AbortController()
    job.current=ctrl
    setBusy(true)
    let saved=0,index=0,failed=0,missing=0
    let problem=""
    const progress=()=>saved+" de "+urls.length+" fotos guardadas · "+(urls.length-saved)+" pendientes"+
      (failed?" · "+failed+" con error":"")+(missing?" · "+missing+" no disponibles":"")
    try{
      const cache=await caches.open(cacheName)
      const keys=new Set((await cache.keys()).map(r=>r.url))
      const pending=urls.filter(url=>!keys.has(new URL(url,location.origin).href))
      saved=urls.length-pending.length
      setSavedCount(saved)
      setStatus(progress())
      async function worker(){
        while(!ctrl.signal.aborted&&navigator.onLine&&index<pending.length){
          const url=pending[index++]
          const request=new AbortController()
          const cancel=()=>request.abort()
          ctrl.signal.addEventListener("abort",cancel,{once:true})
          const timeout=setTimeout(cancel,20000)
          try{
            const res=await fetch(url,{credentials:"omit",redirect:"error",signal:request.signal})
            if(res.status===429){
              problem="Servidor ocupado. Reanuda en unos minutos."
              ctrl.abort()
              return
            }
            if(res.status===404){missing++;continue}
            if(!res.ok||res.headers.get("content-type")!=="image/webp")throw Error()
            await cache.put(url,res)
            saved++
          }catch(e){
            if(e instanceof DOMException&&e.name==="QuotaExceededError"){
              problem="Espacio insuficiente. Libera espacio y reanuda."
              ctrl.abort()
              return
            }
            if(!ctrl.signal.aborted&&navigator.onLine)failed++
          }finally{
            clearTimeout(timeout)
            ctrl.signal.removeEventListener("abort",cancel)
          }
        }
      }
      const timer=setInterval(()=>{setStatus(progress());setSavedCount(saved)},500)
      try{await Promise.all([worker(),worker(),worker()])}finally{clearInterval(timer)}
      setSavedCount(saved)
      const end=saved===urls.length?"Listas para usar sin señal":problem||
        (!navigator.onLine?"Sin conexión. Reanuda al recuperar señal.":ctrl.signal.aborted?"Pausada. Reanuda cuando quieras.":"Reintenta las fotos pendientes.")
      setStatus(progress()+" · "+end)
      window.dispatchEvent(new Event("catalog-photos-ready"))
    }catch{
      ctrl.abort()
      setStatus("No se pudo acceder al almacenamiento de fotos. Reintenta.")
    }finally{if(job.current===ctrl){job.current=null;setBusy(false)}}
  }
  if(!urls.length)return null
  return <div style={{marginBottom:12}}>
    <button onClick={download}>{busy?"Pausar descarga":"Descargar fotos sin conexión"}</button>
    <small role="status" style={{display:"block",marginTop:6}}>{(busy||statusScope===scope)&&status?status:Math.min(savedCount,urls.length)+" de "+urls.length+" fotos guardadas · "+Math.max(0,urls.length-savedCount)+" pendientes"}</small>
    <small className="muted" style={{display:"block",marginTop:4}}>Solo productos con stock en la última copia de BC y foto asignada. Usa Wi-Fi y mantén el catálogo abierto.</small>
  </div>
}
