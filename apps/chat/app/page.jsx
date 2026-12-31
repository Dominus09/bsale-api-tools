'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
import { Search, SquarePen, LogOut, X, Settings2, LockKeyhole, ArrowRight, ChartNoAxesCombined } from 'lucide-react';
import {Brand, IconButton, ContactList, last, Modal, Busy, Avatar, ThemeButton} from './shared';
import {Settings,Usage} from './settings';
import Thread from './thread';
import Sales from './sales';

async function request(route,payload){
  let response;
  try {
    response=await fetch('/api/'+route,{cache:'no-store',credentials:'same-origin',
      signal:AbortSignal.timeout((payload || route==='opportunities')?50000:11000),
      ...(payload && {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)})});
  } catch {
    throw new Error(route==='send'?'Envío sin confirmar. Revisa WhatsApp antes de repetirlo.':'No se pudo conectar con la bandeja.');
  }
  const result=await response.json().catch(()=>null);
  if(!response.ok || !result)throw Object.assign(new Error(result?.detail||'No se pudo completar la operación.'),{status:response.status});
  return result;
}

function Login({run,busy,error}){
  return <main className="signin">
    <section>
      <div className="row"><Brand/><ThemeButton/></div>
      <h1>Iniciar sesión</h1>
      <p>Accede a la bandeja de televentas de Melinka.</p>
      <form onSubmit={e=>{
        e.preventDefault();
        run('login',Object.fromEntries(new FormData(e.currentTarget)))
      }}>
        <label>Usuario<input name="username" autoComplete="username" required/></label>
        <label>Contraseña<input type="password" name="password" autoComplete="current-password" required/></label>
        {error && <div className="alert" role="alert">{error}</div>}
        <button disabled={busy} className="primary">{busy?<Busy/>:<>Entrar a la bandeja<ArrowRight size={17}/></>}</button>
      </form>
      <small><LockKeyhole size={14}/> Acceso privado · La Quillotana</small>
    </section>
  </main>
}

const normalize = text=>text.normalize('NFD').replace(/[\u0300-\u036f+\s]/g,'').toLowerCase();

function Inbox({data,active,select,open}){
  const [search,setSearch]=useState('');
  const [filter,setFilter]=useState('');
  const rows=data.contacts.filter(c=>(!filter||c.status===filter) && normalize(c.name+c.phone).includes(normalize(search)))
    .sort((a,b)=>(last(b)?.ts||0)-(last(a)?.ts||0));
  return <aside className="inbox">
    <div className="filters">
      <div className="row"><h2>Bandeja</h2><button className="primary compose" title="Nueva conversación" aria-label="Nueva conversación" onClick={()=>open('compose')}><SquarePen size={18}/></button></div>
      <div className="search"><Search size={17}/><input placeholder="Buscar nombre o teléfono" aria-label="Buscar conversación" value={search} onChange={e=>setSearch(e.target.value)}/>
        {search && <IconButton label="Limpiar búsqueda" onClick={()=>setSearch('')}><X size={15}/></IconButton>}</div>
      <div className="tabs">{[['','Todas'],['open','Pendientes'],['resolved','Resueltas']].map(([value,label])=>
        <button aria-pressed={value===filter} key={value} onClick={()=>setFilter(value)}>{label}</button>)}</div>
    </div>
    <ContactList contacts={rows} active={active} choose={select}/>
    <Usage data={data} open={()=>open('settings')}/>
  </aside>;
}

export default function ChatPage() {
  const [data,setData]=useState(null);
  const [busy,setBusy]=useState('');
  const [error,setError]=useState('');
  const [offline,setOffline]=useState(false);
  const [phone,pick]=useState('');
  const [panel,open]=useState('');
  const [drafts,write]=useState({});
  const [details,setDetails]=useState(false);
  const [inside,setInside]=useState(false);
  const serial=useRef(0),working=useRef(false);
  const reset=useCallback(()=>{
    serial.current++;setData(false);open('');write({});pick('');setInside(false);setOffline(false);setError('')
  },[]);
  const refresh=useCallback(async()=>{
    const id=++serial.current;
    try {
      const state=await request('state');
      if(id===serial.current){setData(state);setOffline(false)}
    }catch(e){
      if(id!==serial.current)return;
      if(e.status===401)reset();
      else setOffline(true);
    }
  },[reset]);
  const run=useCallback(async(route,body,after)=>{
    if(working.current)return;
    working.current=route;
    setBusy(route);setError('');
    try {
      const result=await request(route,body);
      if(route==='logout')return reset();
      await refresh();
      after?.(result)
    }catch(e){
      if(e.status===401 && route!=='login')reset();
      else {setError(e.message); if(route!=='login')await refresh()}
    }finally{
      working.current=false;setBusy('')
    }
  },[refresh,reset]);
  useEffect(()=>{
    const wide=window.matchMedia('(min-width:1121px)');
    const handle=()=>setDetails(wide.matches);
    handle();wide.addEventListener('change',handle);
    refresh();
    return ()=>wide.removeEventListener('change',handle)
  },[refresh]);
  const logged=!!data;
  useEffect(()=>{
    if(!logged)return;
    const poll=()=>{if(!document.hidden && !working.current)refresh()};
    const timer=setInterval(poll,5000);
    document.addEventListener('visibilitychange',poll);
    return ()=>{clearInterval(timer);document.removeEventListener('visibilitychange',poll)}
  },[refresh,logged]);
  const c=data && (data.contacts.find(x=>x.phone===phone)||data.contacts[0]);
  useEffect(()=>{
    if(!c || !c.unread || panel==='sales' || (!inside && innerWidth<=760) || document.hidden || offline || working.current)return;
    request('contact',{phone:c.phone,read:true}).then(refresh).catch(()=>{});
  },[c,inside,offline,refresh,panel]);
  if(data===null)return <main className="loading"><Brand/>{offline?<button className="outline" onClick={refresh}>Reintentar conexión</button>:<Busy/>}</main>;
  if(!data)return <Login run={run} busy={busy} error={error}/>;
  const select=p=>{
    if(working.current)return;
    pick(p);setInside(true);setError('');open('');
    if(innerWidth<=1120)setDetails(false);
  };
  const close=()=>{open('');setError('')};
  const health=offline?'Sin conexión':data.preview?'Vista previa · Sin envíos':data.contacts.some(x=>x.sync_error)?'Revisar GOWA':
    data.contacts.every(x=>x.last_sync && Date.now()/1000-x.last_sync<90)?'GOWA conectado':'Sincronizando';
  return <div className={'shell'+(inside?' inside':'')+(details?' expanded':'')}>
    <header>
      <Brand/><span className="route">Televentas · Melinka</span>
      <button className={'status'+(data.preview||health!=='GOWA conectado'?' checking':'')}
        title="Ver conexiones" onClick={()=>open('settings')}><i/>{health}</button>
      <button className="sales-open" disabled={!!busy || data.preview} onClick={()=>open('sales')}>
        <ChartNoAxesCombined size={16}/>Ventas
      </button>
      <ThemeButton/>
      <IconButton label="Asistente y consumo" onClick={()=>open('settings')}><Settings2 size={19}/></IconButton>
      <div className="account"><Avatar name={data.username} sm/><b>{data.username}</b></div>
      {!data.preview && <IconButton label="Cerrar sesión" disabled={busy} onClick={()=>run('logout',{})}><LogOut size={18}/></IconButton>}
    </header>
    <main className="workspace">
      <Inbox data={data} active={c.phone} select={select} open={open}/>
      <Thread key={c.phone} c={c} data={data} back={()=>{setInside(false);if(innerWidth<=1120)setDetails(false)}}
        run={run} busy={busy} error={error} offline={offline} details={details} toggle={()=>setDetails(!details)}
        draft={drafts[c.phone]||''} setDraft={v=>write(prev=>({...prev,[c.phone]:v}))}/>
    </main>
    {error && !panel && <div role="alert" className="toast">{error}<IconButton label="Descartar aviso" onClick={()=>setError('')}><X size={17}/></IconButton></div>}
    {panel==='compose' && <Modal title="Nueva conversación" description="Elige un contacto autorizado para la prueba." close={close}>
      <ContactList full contacts={data.contacts} choose={select}/>
    </Modal>}
    {panel==='settings' && <Settings data={data} phone={c.phone} close={close} run={run} busy={busy} error={error}/>}
    {panel==='sales' && <Sales phone={c.phone} close={close} request={request} reset={reset}/>}
  </div>;
}
