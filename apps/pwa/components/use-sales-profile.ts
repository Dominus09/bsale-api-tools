"use client"
import {useState,useEffect} from "react"
import {useField,profileKey} from "./sales-field-provider"
import {santiagoDay} from "@/lib/sales-field"
import {read,save,sameLogin} from "@/lib/sales-storage"
import {ApiError,getSalesClientProfile,type SalesClientProfile} from "@/lib/api"

// The profile page and the simulator use the same seller-scoped offline data.
export function useSalesProfile(id:number){
  const {pack,login}=useField()
  const [cached,offline]=useState(false)
  const [profile,setProfile]=useState<SalesClientProfile|null>(null)
  const [error,setError]=useState("")
  const [revision,setRevision]=useState(0)
  useEffect(()=>{
    const ctrl=new AbortController();setProfile(null);setError("")
    if(!id)return
    const key=pack&&profileKey(pack.catalog.seller,id)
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
        if(e instanceof ApiError&&e.status<500){setError(e.message);return}
        const copy=key&&login?await read<SalesClientProfile>(login,key).catch(()=>null):null
        if(ctrl.signal.aborted)return
        if(copy&&copy.client.client_id===id&&copy.date===pack?.catalog.date&&copy.date===santiagoDay()&&login&&sameLogin(login)){
          offline(true);setProfile(copy)
        }else setError("Ficha sin descargar. Reintenta con conexión.")
      }
    }
    void load()
    return ()=>ctrl.abort()
  },[id,revision,login,pack?.catalog.seller,pack?.catalog.date])
  return {profile:profile?.client.client_id===id?profile:null,cached,error,retry:()=>setRevision(v=>v+1)}
}
