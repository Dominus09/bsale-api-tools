"use client"
import {useState,useEffect} from "react"
import {useField,profileKey} from "./sales-field-provider"
import {santiagoDay} from "@/lib/sales-field"
import {read,save,sameLogin} from "@/lib/sales-storage"
import {ApiError,getSalesClientProfile,type SalesClientProfile} from "@/lib/api"

// The profile page and the simulator use the same seller-scoped offline data.
export function useSalesProfile(id:number){
  const {agenda,login}=useField()
  const seller=agenda?.seller?.code
  const day=agenda?.date
  const [cached,offline]=useState(false)
  const [profile,setProfile]=useState<SalesClientProfile|null>(null)
  const [error,setError]=useState("")
  const [offlineMissing,setOfflineMissing]=useState(false)
  const [revision,setRevision]=useState(0)
  useEffect(()=>{
    const ctrl=new AbortController();setProfile(null);setError("");setOfflineMissing(false)
    if(!id)return
    const key=seller&&profileKey(seller,id)
    offline(false)
    async function load(){
      try{
        if(!navigator.onLine)throw Error()
        const result=await getSalesClientProfile(id,ctrl.signal)
        if(ctrl.signal.aborted||!login||!sameLogin(login))return
        if(result.client.client_id!==id||result.date!==santiagoDay())throw Error()
        setProfile(result)
        if(key)void save(login,key,result).catch(()=>{})
      }catch(e){
        if(ctrl.signal.aborted)return
        if(e instanceof ApiError&&e.status<500){
          if(key&&login&&[403,404].includes(e.status))void save(login,key,null).catch(()=>{})
          setError(e.message);return
        }
        // An explicit 403/404 writes null. Do not resurrect an older opportunity
        // after a client was removed from this seller's route. A never-opened
        // customer's key is undefined, so its compact summary remains usable.
        const copy=key&&login?await read<SalesClientProfile|null>(login,key).catch(()=>null):null
        if(ctrl.signal.aborted||!login||!sameLogin(login))return
        if(copy&&copy.client.client_id===id&&copy.date===day&&copy.date===santiagoDay()){
          offline(true);setProfile(copy)
        }else{
          setOfflineMissing(copy===undefined)
          setError("Ficha sin descargar. Reintenta con conexión.")
        }
      }
    }
    void load()
    return ()=>ctrl.abort()
  },[id,revision,login,seller,day])
  return {profile:profile?.client.client_id===id?profile:null,cached,error,offlineMissing,retry:()=>setRevision(v=>v+1)}
}
