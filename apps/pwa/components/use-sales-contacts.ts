"use client"
import {createContext,useEffect,useState} from "react"
import {ApiError,getContacts,sendContact,type SalesContact} from "@/lib/api"
import {contactQueue,queueContact,clearContact,read,save,sameLogin,type Login} from "@/lib/sales-storage"

export function useContactBook(login:Login|null,seller:string|undefined,date:string|undefined,online:boolean){
  const key=login&&seller&&date?login.key+":"+seller+":"+date:""
  const [version,bump]=useState(0)
  const [state,set]=useState<{key:string;items:SalesContact[];queue:Awaited<ReturnType<typeof contactQueue>>;blocked:number[];message:string}>()
  const retry=()=>bump(n=>n+1)
  useEffect(()=>{
    if(!key||!login||!seller)return
    const session=login,code=seller
    const cache="contacts:"+code
    const ctrl=new AbortController()
    const valid=()=>!ctrl.signal.aborted&&sameLogin(session)
    async function sync(){
      let items:SalesContact[]=[]
      let queue=await contactQueue(session,code)
      const blocked:number[]=[]
      function show(message=""){
        if(valid())set({key,items:[...items],queue:[...queue],blocked:[...blocked],message})
      }
      const snapshot=await read<{date:string;items:SalesContact[]}>(session,cache)
      if(snapshot&&snapshot.date===date)items=snapshot.items
      if(items.length||!online)show(!items.length?"Descarga la cartera con señal para editar contactos.":"")
      if(!online||!valid())return
      try{
        const fresh=await getContacts(ctrl.signal)
        if(!valid()||fresh.seller!==code||!Array.isArray(fresh.items))throw Error()
        items=fresh.items
        await save(session,cache,{date,items})
        for(const entry of queue){
          if(!valid())return
          const index=items.findIndex(c=>c.id===entry.row.id)
          if(index<0){blocked.push(entry.row.id);continue}
          try{
            const row=await sendContact(entry.row,entry.ticket,ctrl.signal)
            if(!valid()||row.seller!==code||row.id!==entry.row.id)throw Error()
            items[index]=row
            await save(session,cache,{date,items})
            await clearContact(session,entry)
            queue=queue.filter(q=>q.ticket!==entry.ticket)
          }catch(e){
            if(e instanceof ApiError&&[409,422,403].includes(e.status))blocked.push(entry.row.id)
            else throw e
          }
        }
        show(blocked.length?"Hay cambios sin aplicar. Revisa el contacto antes de reintentar.":"")
      }catch(e){
        if(!valid())return
        if(e instanceof ApiError&&[401,403].includes(e.status)){
          items=[]
          await save(session,cache,null)
        }
        show("No se pudieron actualizar los contactos.")
      }
    }
    const run=()=>void sync().catch(()=>{if(valid())set({key,items:[],queue:[],blocked:[],message:"Revisa el almacenamiento del dispositivo."})})
    run()
    const timer=online?setInterval(()=>{if(!document.hidden)retry()},120000):undefined
    return ()=>{ctrl.abort();clearInterval(timer)}
  },[key,login,seller,online,date,version])
  const current=key&&state?.key===key?state:null
  const queue=current?.queue??[]
  const items=(current?.items??[]).map(row=>{
    const pending=queue.find(q=>q.row.id===row.id)
    return pending&&!current?.blocked.includes(row.id)?pending.row:row
  })
  const byId=new Map(items.map(c=>[c.id,c]))
  async function submit(row:SalesContact){
    if(!login||!key||seller!==row.seller||!byId.has(row.id))throw Error()
    await queueContact(login,{row,ticket:crypto.randomUUID()})
    retry()
  }
  async function discard(id:number){
    const entry=queue.find(q=>q.row.id===id)
    if(!login||!entry)return
    await clearContact(login,entry)
    retry()
  }
  return {items,byId,queue,submit,discard,retry,blocked:current?.blocked??[],message:current?.message}
}

export const ContactContext=createContext<ReturnType<typeof useContactBook>|null>(null)
export function contactWhatsapp(row:SalesContact|undefined,fallback?:string){
  if(!row?.updated&&row?.data.whatsapp==="none")return fallback
  if(!row)return fallback
  const k=row.data.whatsapp
  return k==="none"?undefined:"https://wa.me/56"+row.data[k]
}
