"use client"
import {createContext,useContext,useEffect,useState} from "react"
import {getSalesPublications,type SalesPublications,getFieldCatalog,getSalesPortfolio,getSalesClientProfile,ApiError,type FieldCatalog,type SalesPortfolio,type SalesToday,type SalesClientProfile} from "@/lib/api"
import {read,save,sameLogin,type Login} from "@/lib/sales-storage"
import {santiagoDay} from "@/lib/sales-field"

type Pack={catalog:FieldCatalog;portfolio:SalesPortfolio;at:number}
const Field=createContext<{buyers?:ReadonlySet<number>;agenda?:SalesToday|null;pack:Pack|null;login:Login|null;status:string;publications:SalesPublications|null;client:number;product?:number;openOrder:(id:number,variant?:number)=>void;choose:(n:number)=>void;refresh:()=>void}>({
  pack:null,login:null,status:"",publications:null,client:0,openOrder:()=>{},choose:()=>{},refresh:()=>{}
})
export const useField=()=>useContext(Field)
export const profileKey=(seller:string,id:number)=>"profile:"+seller+":"+id
export function FieldProvider({login,day,online,children,buyers}:{buyers?:ReadonlySet<number>;login:Login|null;day:SalesToday|null;online:boolean;children:React.ReactNode}){
  const [pack,set]=useState<Pack|null>(null)
  const [status,message]=useState("")
  const [client,choose]=useState(0)
  const [product,pick]=useState<number>()
  function openOrder(id:number,variant?:number){
    choose(id);pick(variant);location.hash="orders"
  }
  const [rev,bump]=useState(0)
  const [publications,setPublications]=useState<SalesPublications|null>(null)
  const seller=day?.seller?.code
  const date=day?.date
  const journey=day?.journey?.id
  useEffect(()=>{
    if(!login||!seller||!date)return
    const ctrl=new AbortController()
    const signal=ctrl.signal
    const valid=()=>!signal.aborted&&sameLogin(login)
    async function prepare(login:Login,seller:string){
      const cached=await read<Pack>(login,"field").catch(()=>undefined)
      if(!valid())return
      const usable=cached?.catalog.seller===seller&&cached.catalog.date===date&&cached.catalog.price_source==="raw-v2"&&cached.catalog.items.every(p=>p.mode)?cached:null
      set(usable)
      if(!online){message(usable?"Copia de hoy":"Sin descarga de catálogo y cartera");return}
      if("serviceWorker" in navigator)void navigator.serviceWorker.ready.then(r=>{if(valid())r.active?.postMessage({type:"PREPARE_SELLER_SHELL"})}).catch(()=>{})
      message("Preparando catálogo y cartera…")
      try{
        let next=usable
        // Refresh a pre-RUT copy on first connection, even inside the 5 min TTL.
        // Offline the old copy and its drafts remain usable by name or code.
        if(!next||rev||Date.now()-next.at>300000||next.portfolio.items.some(c=>c.rut===undefined)){
          const [catalog,portfolio]=await Promise.all([getFieldCatalog(signal),getSalesPortfolio("all","",0,signal)])
          if(catalog.seller!==seller||catalog.date!==date||portfolio.date!==date||!catalog.items.length||catalog.items.some(p=>!p.mode))throw Error()
          while(portfolio.has_more){
            const more=await getSalesPortfolio("all","",portfolio.items.length,signal)
            if(more.date!==date||(!more.items.length&&more.has_more))throw Error()
            portfolio.items.push(...more.items)
            portfolio.has_more=more.has_more
          }
          if(!valid())return
          next={catalog,portfolio,at:Date.now()}
          set(next)
          await save(login,"field",next)
        }
        if(!valid())return
        message("Catálogo y cartera guardados")
        if(!journey)return
        const rows=day?.items??[]
        let ready=0
        for(const row of rows){
          if(!valid())return
          const key=profileKey(seller,row.client_bsale_id)
          const copy=await read<SalesClientProfile>(login,key)
          if(copy?.date===date)ready++
          else{
            try{
              const profile=await getSalesClientProfile(row.client_bsale_id,signal)
              if(!valid())return
              if(profile.date===date){await save(login,key,profile);ready++}
            }catch(e){if(e instanceof ApiError&&e.status===403)throw e}
          }
          if(valid())message("Catálogo y cartera guardados · Fichas de ruta "+ready+"/"+rows.length)
        }
      }catch(e){
        if(!valid())return
        if(e instanceof ApiError&&[401,403].includes(e.status)){set(null);await save(login,"field",null).catch(()=>{})}
        message("Descarga incompleta. Reintenta con señal.")
      }
    }
    void prepare(login,seller).catch(()=>{if(valid())message("No se pudo guardar la copia.")})
    const timer=setInterval(()=>{if(!document.hidden&&navigator.onLine&&date===santiagoDay())bump(n=>n+1)},900000)
    return ()=>{ctrl.abort();clearInterval(timer)}
  },[login,seller,date,online,rev,journey])
  useEffect(()=>{
    if(!login||!seller||!date){setPublications(null);return}
    const ctrl=new AbortController()
    const valid=()=>!ctrl.signal.aborted&&sameLogin(login)
    const key="publications:"+seller
    async function load(){
      const copy=await read<SalesPublications>(login!,key).catch(()=>null)
      if(valid()&&copy&&copy.seller===seller)setPublications(current=>
        current&&current.seller===seller&&current.date===date?current:copy)
      if(!online)return
      try{
        const data=await getSalesPublications(ctrl.signal)
        if(!valid()||data.seller!==seller||data.date!==date)return
        setPublications(data)
        await save(login!,key,data)
      }catch(e){
        if(valid()&&e instanceof ApiError&&[401,403].includes(e.status)){
          setPublications(null);await save(login!,key,null).catch(()=>{})
        }
      }
    }
    void load()
    const timer=setInterval(()=>{if(!document.hidden)void load()},300000)
    return ()=>{ctrl.abort();clearInterval(timer)}
  },[login,seller,date,online,rev])
  const current=pack?.catalog.seller===seller&&pack?.catalog.date===date?pack:null
  return <Field.Provider value={{buyers,login,agenda:day,pack:current,status,publications:publications?.seller===seller?publications:null,client,product,openOrder,choose:n=>{choose(n);pick(undefined)},refresh:()=>bump(n=>n+1)}}>{children}</Field.Provider>
}
export function Preparation({offline=false}:{offline?:boolean}){
  const {status,refresh,pack}=useField()
  return <div className="sales-line field-copy"><small className={offline?"order-alert":undefined}>{offline&&"Sin conexión · "}{status}{pack&&" · "+new Date(pack.at).toLocaleTimeString("es-CL",{hour:"2-digit",minute:"2-digit"})}</small><button onClick={refresh} aria-label="Actualizar descarga">↻</button></div>
}
