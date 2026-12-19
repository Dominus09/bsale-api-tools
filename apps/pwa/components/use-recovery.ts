"use client"
import {useEffect,useState} from "react"
import {ApiError,getRecovery,getRecoveryTasks,saveRecovery,type RecoveryTask} from "@/lib/api"
import {read,save,sameLogin,recoveryQueue,storeEvent,type Login} from "@/lib/sales-storage"
import {overlay,type EventRow,type Recovery} from "@/lib/sales-recovery"

type Snapshot={data:Recovery;tasks:RecoveryTask[]}
type State={key:string;copy?:Snapshot;queue:EventRow[];error?:string;blocked?:EventRow[]}

export function useRecovery(login:Login|null,seller:string|undefined,date:string|undefined,online:boolean){
  const key=login&&seller&&date?login.key+":"+seller+":"+date:""
  const [result,set]=useState<State>()
  const [rev,bump]=useState(0)
  const refresh=()=>bump(n=>n+1)
  useEffect(()=>{
    if(!key||!login||!seller)return
    const user=login,code=seller
    const cache="recovery:"+code
    const ctrl=new AbortController()
    const active=()=>!ctrl.signal.aborted&&sameLogin(user)
    let running=false
    async function sync(){
      if(running||!active())return
      running=true
      try{
        const queue=await recoveryQueue(user,code)
        let copy=await read<Snapshot>(user,cache)
        if(copy?.data.date!==date||copy?.data.seller!==code)copy=undefined
        if(!active())return
        set({key,copy,queue})
        if(!online)return
        const blocked:EventRow[]=[],sent:EventRow[]=[]
        for(const event of queue){
          if(!active())return
          try{
            if(!(await saveRecovery(event.client,event.body)).saved)throw Error()
            sent.push(event)
          }catch(e){
            if(e instanceof ApiError&&[404,409,422].includes(e.status))blocked.push(event)
            else throw e
          }
        }
        const [data,tasks]=await Promise.all([getRecovery(ctrl.signal),getRecoveryTasks(ctrl.signal)])
        if(!active()||data.seller!==code||tasks.seller!==code||data.date!==date)return
        copy={data,tasks:tasks.items}
        // Persist the server view before removing local results. Replays use the same UUID.
        await save(user,cache,copy)
        for(const event of sent)if(active())await storeEvent(user,event,true)
        const left=await recoveryQueue(user,code)
        if(active())set({key,copy,queue:left,blocked})
      }catch(e){
        if(active())set(old=>({...(old?.key===key?old:{key,queue:[]}),error:e instanceof ApiError?e.message:"No se pudo actualizar Recuperar. Revisa la conexión o el almacenamiento."}))
      }finally{running=false}
    }
    void sync()
    const onShow=()=>{if(!document.hidden)void sync()}
    const timer=setInterval(onShow,60000)
    document.addEventListener("visibilitychange",onShow)
    return ()=>{ctrl.abort();clearInterval(timer);document.removeEventListener("visibilitychange",onShow)}
  },[key,login,seller,date,online,rev])
  const state=result?.key===key?result:undefined
  async function record(event:EventRow){
    if(!login||event.body.seller!==seller)throw Error()
    await storeEvent(login,event)
    set(old=>old?.key===key?{...old,queue:[...old.queue,event]}:old)
    refresh()
  }
  const queue=state?.queue??[]
  const data=state?.copy?.data
  return {data,rows:data?.items.map(r=>overlay(r,queue)),tasks:state?.copy?.tasks??[],queue,
    blocked:state?.blocked??[],error:state?.error,refresh,record}
}
