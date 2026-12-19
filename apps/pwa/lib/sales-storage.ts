import {getSessionUserId,getToken} from "./auth"
import type {Visit} from "./sales-field"

// Replaceable downloads belong to this login. Pending visits survive reauthentication.
const DB="quillotana-sales-v1"
export function fieldLogin(){
  const uid=getSessionUserId()
  if(!uid||!getToken())throw Error("Sesión no disponible.")
  let key=localStorage.getItem("sales-login")
  if(!key){key=crypto.randomUUID();localStorage.setItem("sales-login",key)}
  return {uid,key:uid+":"+key}
}
export type Login=ReturnType<typeof fieldLogin>
export function sameLogin(login:Login){
  return !!getToken()&&login.uid===getSessionUserId()&&login.key===login.uid+":"+localStorage.getItem("sales-login")
}
function run<T>(store:string,write:boolean,op:(s:IDBObjectStore)=>IDBRequest):Promise<T>{
  return new Promise((resolve,reject)=>{
    const req=indexedDB.open(DB,1)
    req.onupgradeneeded=()=>{
      req.result.createObjectStore("copies")
      req.result.createObjectStore("visits")
    }
    req.onerror=()=>reject(req.error)
    req.onblocked=()=>reject(Error("Almacenamiento bloqueado"))
    req.onsuccess=()=>{
      const db=req.result
      try{
        const tx=db.transaction(store,write?"readwrite":"readonly")
        tx.onabort=()=>reject(tx.error)
        const action=op(tx.objectStore(store))
        tx.oncomplete=()=>resolve(action.result)
      }catch(e){reject(e)}finally{db.close()}
    }
  })
}
export function clearCopies(){
  return run("copies",true,s=>s.clear())
}
export function read<T>(login:Login,key:string){
  return run<T|undefined>("copies",false,s=>s.get(login.key+":"+key))
}
export function save(login:Login,key:string,value:unknown){
  if(!sameLogin(login))return Promise.reject(Error("Sesión modificada"))
  return run("copies",true,s=>s.put(value,login.key+":"+key))
}
const visitKey=(login:Login,v:Visit)=>[login.uid,v.seller,v.date,v.journey,v.client]
export function enqueue(login:Login,v:Visit){
  if(!sameLogin(login))throw Error("Sesión modificada")
  return run("visits",true,s=>s.add(v,visitKey(login,v)))
}
export function remove(login:Login,v:Visit){
  return run("visits",true,s=>s.delete(visitKey(login,v)))
}
export function pendingVisits(login:Login,seller:string){
  return run<Visit[]>("visits",false,s=>s.getAll(IDBKeyRange.bound([login.uid,seller],[login.uid,seller,[]])))
}

// Borradores locales. La copia del catálogo y los tokens se renuevan por separado.
import type {DraftLine} from "./sales-field"
export type Draft={
  discountTicket?:string
  rev:number;lines:DraftLine[];skip?:number[];client?:number
  store?:string;payment?:string;delivery?:string
  stage?:"sent"|"accepted"|"rejected"|"registered";snapshot?:string;proposal?:string
  checked?:number[];reason?:string;folio?:number;date?:string
}
export function listDrafts(login:Login,seller:string):Promise<Draft[]>{
  return new Promise((resolve,reject)=>{
    if(!sameLogin(login)||!seller)throw Error("Sesión inválida")
    const req=indexedDB.open("quillotana-sales-drafts",1)
    req.onupgradeneeded=()=>{req.result.createObjectStore("drafts")}
    req.onerror=()=>reject(req.error)
    req.onblocked=()=>reject(Error("Base ocupada"))
    req.onsuccess=()=>{
      const db=req.result
      try{
        const table=db.transaction("drafts").objectStore("drafts")
        const rows=table.getAll(IDBKeyRange.bound([login.uid,seller],[login.uid,seller,[]]))
        rows.onerror=()=>reject(rows.error)
        rows.onsuccess=()=>resolve(sameLogin(login)?rows.result.filter(d=>d.lines.length):[])
      }catch(e){reject(e)}finally{db.close()}
    }
  })
}
export function localDraft(login:Login,seller:string,client:number,change?:Draft):Promise<Draft>{
  return new Promise((resolve,reject)=>{
    if(!sameLogin(login)||!seller||!Number.isSafeInteger(client)||client<=0)throw Error("Sesión inválida")
    const key=[login.uid,seller,client]
    const req=indexedDB.open("quillotana-sales-drafts",1)
    req.onupgradeneeded=()=>{req.result.createObjectStore("drafts")}
    req.onerror=()=>reject(req.error)
    req.onblocked=()=>reject(Error("Base ocupada"))
    req.onsuccess=()=>{
      const db=req.result
      try{
        const tx=db.transaction("drafts",change?"readwrite":"readonly")
        const table=tx.objectStore("drafts")
        let result:Draft
        tx.onabort=()=>reject(tx.error??Error("Borrador modificado"))
        tx.oncomplete=()=>resolve(result)
        const read=table.get(key)
        read.onsuccess=()=>{
          result=read.result??{rev:0,lines:[]}
          if(!change)return
          if(!sameLogin(login)||result.rev!==change.rev||change.lines.length!==new Set(change.lines.map(l=>l.id)).size||change.lines.some(l=>
              !Number.isSafeInteger(l.id)||l.id<=0||!Number.isSafeInteger(l.count)||l.count<1||l.count>999999)){
            tx.abort()
            return
          }
          result={...change,rev:result.rev+1,client}
          table.put(result,key)
        }
      }catch(e){reject(e)}finally{db.close()}
    }
  })
}

// A string prefix keeps the outbox outside user ID ranges for visits.
type QueuedContact={row:import("./api").SalesContact;ticket:string}
const contactKey=(login:Login,seller:string)=>["contacts",login.uid,seller]
export function contactQueue(login:Login,seller:string){
  const key=contactKey(login,seller)
  return run<QueuedContact[]>("visits",false,s=>s.getAll(IDBKeyRange.bound(key,[...key,[]])))
}
export function queueContact(login:Login,entry:QueuedContact){
  if(!sameLogin(login))throw Error("Sesión modificada")
  return run("visits",true,s=>s.add(entry,[...contactKey(login,entry.row.seller),entry.row.id]))
}
export function clearContact(login:Login,entry:QueuedContact){
  if(!sameLogin(login))throw Error("Sesión modificada")
  return run("visits",true,s=>{
    const key=[...contactKey(login,entry.row.seller),entry.row.id]
    const request=s.get(key)
    request.onsuccess=()=>{if(request.result?.ticket===entry.ticket)s.delete(key)}
    return request
  })
}

// Separate namespace from visits and telephone corrections. Keep pending work
// across reauthentication, scoped to both account and seller.
import type {EventRow} from "./sales-recovery"
const recoveryKey=(login:Login,seller:string)=>["recovery",login.uid,seller]
export function recoveryQueue(login:Login,seller:string){
  const key=recoveryKey(login,seller)
  return run<EventRow[]>("visits",false,s=>s.getAll(IDBKeyRange.bound(key,[...key,[]])))
}
export function storeEvent(login:Login,row:EventRow,remove=false){
  if(!sameLogin(login))throw Error("Sesión modificada")
  const b=row.body
  const key=[...recoveryKey(login,b.seller),b.occurred_at,b.request_id]
  return run("visits",true,s=>remove?s.delete(key):s.add(row,key))
}
