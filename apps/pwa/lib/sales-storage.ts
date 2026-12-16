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
