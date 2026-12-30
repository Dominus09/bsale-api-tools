import { useRef, useEffect, useState } from 'react';
import { X, MessageCircle, Check, CircleCheck, ChevronRight, PencilLine, Sparkles, Zap, Loader2, Sun, Moon } from 'lucide-react';

export const modes = [
  ['manual','Manual',PencilLine,'Tú escribes y envías. Sin consumo de IA.'],
  ['copilot','Copiloto',Sparkles,'Luna propone una respuesta solo cuando se la pides.'],
  ['auto','Automático',Zap,'Luna responde a mensajes nuevos con !prueba.'],
];
export const money = micros => 'US$' + (micros/1e6).toLocaleString('es-CL',{minimumFractionDigits:2,maximumFractionDigits:6});
export const dial = p => '+'+p.slice(0,2)+' '+p[2]+' '+p.slice(3,7)+' '+p.slice(7);
export const last = c => c.messages.at(-1);
// Format presentation only. React escapes each text node, and the raw body
// remains untouched for copying into the composer or sending via WhatsApp.
export function MessageText({body,author}) {
  const text = author==='erp' ? body.replace(/^\[(?:Piloto ERP|Cotizador automático)\] +/, '') : body;
  const bold = /(^|[\s(¡¿])\*([^\s*](?:[^*\r\n]*[^\s*])?)\*(?=$|[\s).,!?;:])/g;
  const parts = [];
  let start = 0;
  for (const match of text.matchAll(bold)) {
    parts.push(text.slice(start,match.index+match[1].length), <strong key={match.index}>{match[2]}</strong>);
    start = match.index+match[0].length;
  }
  return parts.length ? [...parts,text.slice(start)] : text;
}
const local = (ts, options) => new Date(ts*1000).toLocaleString('es-CL',{...options,timeZone:'America/Santiago'});
export const timeOf = ts => local(ts,{hour:'2-digit',minute:'2-digit',hour12:false});
export function day(ts,short=false) {
  const fmt = n => local(n, {day:'numeric',month:'short',year:'numeric'});
  const now = Date.now()/1000;
  if(fmt(ts)===fmt(now)) return short ? timeOf(ts) : 'Hoy';
  if(fmt(ts)===fmt(now-86400)) return 'Ayer';
  return short ? local(ts,{day:'numeric',month:'short'}) : fmt(ts);
}
export function Brand() {
  return <div className="brand">
    <img src="/icon.png" width="48" height="48" alt=""/>
    <span>Quillotana <b>Chat</b></span></div>;
}
export function ThemeButton() {
  const [dark, setDark] = useState(false);
  function apply(value) {
    document.documentElement.dataset.theme = value;
    setDark(value === 'dark');
  }
  useEffect(() => {
    const system = window.matchMedia('(prefers-color-scheme: dark)');
    function sync() {
      let value;
      try { value = localStorage.getItem('qc.theme'); }
      catch { value = document.documentElement.dataset.theme; }
      apply(value === 'dark' || value === 'light' ? value : system.matches ? 'dark' : 'light');
    }
    function changed(event) {
      if (event.key === 'qc.theme' || event.key === null) sync();
    }
    sync();
    system.addEventListener('change', sync);
    window.addEventListener('storage', changed);
    return () => {
      system.removeEventListener('change', sync);
      window.removeEventListener('storage', changed);
    };
  }, []);
  function toggle() {
    const value = dark ? 'light' : 'dark';
    apply(value);
    try { localStorage.setItem('qc.theme', value); } catch { /* Keep this page usable without storage. */ }
  }
  return <IconButton className="icon theme-toggle" label={dark ? 'Activar modo claro' : 'Activar modo oscuro'} onClick={toggle}>
    {dark ? <Sun size={19}/> : <Moon size={19}/>}
  </IconButton>;
}
export function IconButton({label,children,...rest}) {
  return <button type="button" aria-label={label} title={label} className="icon" {...rest}>{children}</button>;
}
export function Avatar({name,sm=false}) {
  const initials = name.trim().split(/\s+/).slice(0,2).map(w=>w[0]).join('').toUpperCase();
  const tint = Array.from(name).reduce((n,c)=>n+c.charCodeAt(0),0)%6;
  return <span aria-hidden="true" className={'avatar t'+tint+(sm?' small':'')}>{initials}</span>;
}
export function Customer({contact:c}) {
  return <div className="identity"><Avatar name={c.name}/><div className="grow">
    <h3>{c.name}</h3><small>{dial(c.phone)}</small></div></div>;
}
export function Modal({title,description,close,children}) {
  const ref = useRef(null);
  useEffect(()=>{ const node = ref.current; node.showModal(); return ()=>node.close(); },[]);
  return <dialog ref={ref} aria-label={title} onCancel={close} onClick={e=>{if(e.target===e.currentTarget)close()}}>
    <section className="dialog">
      <div className="row"><h2>{title}</h2><IconButton label="Cerrar" onClick={close}><X/></IconButton></div>
      {description && <p>{description}</p>}
      {children}
    </section></dialog>;
}
export function Busy(){return <Loader2 aria-label="Cargando" className="spin"/>}
export function ContactList({contacts,active='',choose,full=false}) {
  return <div className="list">
    {!contacts.length && <div className="empty"><MessageCircle/>Sin conversaciones en esta vista.</div>}
    {contacts.map(c=>{
      const m = last(c);
      return <button key={c.phone} className={'contact'+(c.phone===active?' current':'')} onClick={()=>choose(c.phone)}>
        {full ? <><Customer contact={c}/><ChevronRight/></> :
        <><Avatar name={c.name}/><span className="grow">
        <span className="row"><strong>{c.name}</strong><small>{m && day(m.ts,true)}</small></span>
        <span className="snippet">
          {!!m?.outgoing && <Check size={15}/>}<span>{m?.outgoing ? <MessageText body={m.body} author={m.author}/> : m?.body || 'Iniciar conversación'}</span>
          {c.unread ? <i>{c.unread}</i> : c.status==='resolved' ? <CircleCheck size={15}/> : c.mode!=='manual' && <Sparkles size={14}/>}
        </span></span></>}
      </button>;
    })}
  </div>;
}
