import {useEffect, useRef, useState} from 'react';
import {ArrowLeft, Check, ChevronRight, ClipboardList, Copy, Plus, RefreshCw, Search, Trash2, X} from 'lucide-react';
import {Busy, day, IconButton, Modal, timeOf} from './shared';
import './sales.css';

const tabs = {opportunities:'Oportunidades',orders:'Pedidos',aliases:'Aprendizaje'};
const priorities = {high:'Alta',medium:'Media',low:'Baja',review:'Revisar'};
const states = {pending:'Pendiente',approved:'Aprobado',rejected:'Descartado'};
const fmt = value => Number(value).toLocaleString('es-CL',{style:'currency',currency:'CLP'});
const date = iso => iso ? iso.split('-').reverse().join('/') : 'Sin registro';
const days = n => n===0 ? 'Hoy' : n===1 ? 'Ayer' : n==null ? 'Sin compras' : 'Hace '+n+' días';
const norm = q => q.trim().toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g,'');

function CopyText({value,label,editable=false}){
  const [text,write]=useState(value);
  const [result,notify]=useState('');
  const field=useRef(null);
  async function copy(){
    try{
      await navigator.clipboard.writeText(text);
      notify('Copiado');
    }catch{
      field.current?.select();
      notify('Selecciona Copiar en tu dispositivo.');
    }
  }
  return <div className="sales-copy">
    <label>{label}<textarea ref={field} rows={editable?3:5} value={text} readOnly={!editable}
      onChange={e=>{write(e.target.value);notify('')}}/></label>
    <div className="row">
      <small role="status">{result || (editable?'Solo tú decides si lo envías.':'Ingreso manual en Bsale.')}</small>
      <button className="outline" disabled={!text.trim()} onClick={copy}>
        {result==='Copiado'?<Check size={15}/>:<Copy size={15}/>}Copiar
      </button>
    </div>
  </div>
}

function Opportunity({client:c}){
  return <>
    <div className="row"><h3>{c.name}</h3><span className={'tag '+c.priority}>{c.priority==='review'?'Por revisar':'Prioridad '+priorities[c.priority].toLowerCase()}</span></div>
    <p>{c.reason}</p>
    <dl className="sales-metrics">
      <div><dt>Última compra</dt><dd>{date(c.last_date)}</dd></div>
      <div><dt>Días con compras</dt><dd>{c.purchase_days}</dd></div>
      <div><dt>Frecuencia</dt><dd>{c.cadence_days ? (c.cadence_days===1?'Diaria':'Cada '+c.cadence_days+' días'):'Sin patrón'}</dd></div>
    </dl>
    <div>
      <h4>Productos para sugerir</h4>
      {!c.products.length && <p>Sin sugerencias disponibles para este cliente.</p>}
      {c.products.map(p=><div className="sales-product" key={p.variant_id}>
        <b>{p.name}</b>
        <small>{days(p.days_since)} · {p.purchase_days} {p.purchase_days===1?'día con compra':'días con compras'}
          {p.typical_quantity!=null && ' · Habitual '+p.typical_quantity+' '+p.unit}</small>
        <span>{p.price_label}</span>
      </div>)}
    </div>
    {c.draft && <CopyText label="Saludo para revisar" value={c.draft} editable/>}
  </>
}

function Order({order:o,save,busy}){
  const [action,confirm]=useState('');
  return <>
    <div className="row"><h3>{o.contact}</h3><span className={'tag '+o.status}>{states[o.status]}</span></div>
    <small>Pedido #{o.id} · {day(o.ts)} · {timeOf(o.ts)}</small>
    <div>
      {o.lines.map(l=><div className="sales-product" key={l.variant}>
        <b>{l.name}</b>
        <div className="row"><small>{l.amount}</small><strong>{fmt(l.subtotal)}</strong></div>
      </div>)}
      <div className="sales-total row"><strong>Total con impuestos</strong><strong>{fmt(o.total)}</strong></div>
    </div>
    {o.status==='pending' && <>
      <p>Revisa los productos antes de aprobar. El equipo deberá ingresar la orden de compra en Bsale.</p>
      {action ? <div className="box">
        <strong>¿{action==='approve'?'Aprobar':'Descartar'} el pedido #{o.id} de {o.contact}?</strong>
        <div className="actions">
          <button className="outline" disabled={busy} onClick={()=>confirm('')}>Cancelar</button>
          <button className="primary" disabled={busy} onClick={()=>save('orders',{id:o.id,action},o.id)}>
            {busy && <Busy/>}{action==='approve'?'Confirmar aprobación':'Confirmar descarte'}
          </button>
        </div>
      </div> : <div className="actions">
        <button className="outline" disabled={busy} onClick={()=>confirm('reject')}>Descartar</button>
        <button className="primary" disabled={busy} onClick={()=>confirm('approve')}><Check size={16}/> Aprobar</button>
      </div>}
    </>}
    {o.status==='approved' && <CopyText label="Resumen para preparar la OC" value={o.summary}/>}
  </>
}

function Registry({data,orders,save,busy,selected}){
  const [chosen,pick]=useState(selected);
  const [filter,search]=useState('');
  const [pending,onlyPending]=useState(orders && selected==null && data.orders.some(o=>o.status==='pending'));
  const rows=orders ? data.orders : data.clients;
  const visible=rows.filter(r=>(!pending || r.status==='pending') &&
    norm(orders ? r.contact+' '+r.id : r.name).includes(norm(filter)));
  const current=visible.find(r=>r.id===chosen) || visible[0];
  return <div className={'sales-grid'+(chosen!=null?' inspecting':'')}>
    <div className="sales-index">
      <div className="search">
        <Search size={16}/><input aria-label="Buscar cliente" placeholder="Buscar cliente" value={filter}
          onChange={e=>search(e.target.value)}/>
        {filter && <IconButton label="Limpiar filtro" onClick={()=>search('')}><X size={14}/></IconButton>}
      </div>
      {orders ? <div className="tabs">
        <button aria-pressed={pending} onClick={()=>onlyPending(true)}>Pendientes ({rows.filter(o=>o.status==='pending').length})</button>
        <button aria-pressed={!pending} onClick={()=>onlyPending(false)}>Todos ({rows.length})</button>
      </div> : <small>{visible.length} de {rows.length} clientes · {data.days} días al {date(data.as_of)}</small>}
      <div className="sales-rows">
        {!visible.length && <p className="empty">{filter?'Sin coincidencias.':orders?'Sin pedidos en esta vista.':'No hay clientes en la ruta.'}</p>}
        {visible.map(r=><button key={r.id} aria-pressed={current?.id===r.id} disabled={busy} onClick={()=>pick(r.id)}>
          <span className="grow">
            <b>{orders?r.contact:r.name}</b>
            <span className="row">
              <small>{orders?'#'+r.id+' · '+fmt(r.total):days(r.days_since)}</small>
              <span className={'tag '+(orders?r.status:r.priority)}>{orders?states[r.status]:priorities[r.priority]}</span>
            </span>
          </span>
          <ChevronRight size={15}/>
        </button>)}
      </div>
    </div>
    <section className="sales-detail" key={current?.id}>
      <button className="text-button sales-back" disabled={busy} onClick={()=>pick(null)}><ArrowLeft size={15}/>Volver a la lista</button>
      {current ? orders ? <Order order={current} save={save} busy={busy}/> : <Opportunity client={current}/> :
        <div className="empty"><ClipboardList/>Sin resultados</div>}
    </section>
  </div>
}

function Learning({data,call,busy,save,phone}){
  const [phrase,setPhrase]=useState('');
  const [query,search]=useState('');
  const [results,show]=useState(null);
  const [product,choose]=useState(null);
  const [removing,remove]=useState(null);
  const valid=query.trim().length>=2;
  function lookup(e){
    e.preventDefault();
    if(!valid || busy)return;
    show(null);
    call('catalog',{phone,query:query.trim()},result=>show(result.items))
  }
  return <div className="sales-learning">
    <section className="sales-detail">
      <h3>Enseñar una expresión</h3>
      <p>Cuando un cliente use este apodo con una cantidad, Luna podrá proponer el producto y pedir confirmación. Guarda solo el apodo, sin cantidades ni datos personales.</p>
      <label>Cómo lo pide el cliente
        <input autoComplete="off" disabled={busy} maxLength={55} placeholder="Ej. Cristal grande"
          value={phrase} onChange={e=>setPhrase(e.target.value)}/>
      </label>
      {!product ? <>
        <form onSubmit={lookup}>
          <label htmlFor="sales-query">Producto en el ERP</label>
          <div className="quote-search">
            <input id="sales-query" autoComplete="off" disabled={busy} value={query} maxLength={80}
              placeholder="Nombre o código de barras" onChange={e=>{search(e.target.value);show(null)}}/>
            <button className="primary" disabled={!valid || busy}>{busy?<Busy/>:<Search size={16}/>}Buscar</button>
          </div>
        </form>
        {results && (results.length ? <div className="quote-results">
          {results.map(p=><button key={p.id} disabled={busy} onClick={()=>choose(p)}>
            <span className="product-info"><b>{p.name}</b><small>{[p.type,p.barcode].filter(Boolean).join(' · ')}</small></span>
            <ChevronRight size={15}/>
          </button>)}
        </div> : <p role="status">Sin coincidencias. Prueba otra marca o formato.</p>)}
      </> : <div className="box">
        <small>Producto elegido</small>
        <b>{product.name}</b>
        <small>{[product.type,product.barcode].filter(Boolean).join(' · ')}</small>
        <div className="actions">
          <button className="outline" disabled={busy} onClick={()=>choose(null)}>Cambiar</button>
          <button className="primary" disabled={busy || phrase.trim().length<3}
            onClick={()=>save('aliases',{phrase:phrase.trim(),variant:product.id})}>
            {busy ? <Busy/>:<Plus size={16}/>}Confirmar asociación
          </button>
        </div>
      </div>}
    </section>
    <section className="sales-detail">
      <h3>Expresiones guardadas ({data.aliases.length})</h3>
      {!data.aliases.length && <p>Aquí podrás revisar y quitar las frases que use Luna.</p>}
      {data.aliases.map(a=><div className="sales-product" key={a.id}>
        <div className="row"><b>«{a.phrase}»</b><IconButton label={'Eliminar '+a.phrase} disabled={busy}
          onClick={()=>remove(a.id)}><Trash2 size={15}/></IconButton></div>
        <span>{a.name}</span>
        {removing===a.id && <div className="box">
          <strong>¿Eliminar esta asociación para todos los clientes?</strong>
          <div className="actions">
            <button className="outline" disabled={busy} onClick={()=>remove(null)}>Cancelar</button>
            <button className="primary" disabled={busy} onClick={()=>save('aliases/remove',{id:a.id})}>Confirmar eliminación</button>
          </div>
        </div>}
      </div>)}
    </section>
  </div>
}

function Section({tab,phone,request,reset}){
  const [data,setData]=useState(null);
  const [error,warn]=useState('');
  const [busy,lock]=useState(false);
  const [selected,select]=useState(null);
  const active=useRef(0);
  async function call(route,body,done){
    const id=++active.current;
    warn('');lock(true);
    try{
      const result=await request(route,body);
      if(active.current===id)done(result);
    }catch(e){
      if(active.current!==id)return;
      if(e.status===401)reset();
      else warn(e.message);
    }finally{if(active.current===id)lock(false)}
  }
  function load(id=null){
    select(id);setData(null);
    call(tab,null,setData);
  }
  useEffect(()=>{load();return ()=>{active.current++}},[]);
  const save=(route,body,id)=>call(route,body,()=>load(id));
  return <>
    {error && <div role="alert" className="alert row"><span>{error}</span>
      <button className="outline" onClick={()=>load()}>Actualizar</button></div>}
    {data ? tab==='aliases' ? <Learning {...{data,call,busy,save,phone}}/> :
      <Registry {...{data,busy,save,selected}} orders={tab==='orders'}/> :
      busy && <div role="status" className="empty"><Busy/>Consultando datos…</div>}
  </>
}

export default function Sales({phone,request,reset,close}){
  const [tab,open]=useState('opportunities');
  const [version,refresh]=useState(0);
  return <Modal title="Ventas · Melinka" close={close}>
    <div className="sales">
      <div className="sales-nav">
        <div className="tabs" role="group" aria-label="Herramientas de ventas">
          {Object.entries(tabs).map(([key,title])=><button key={key}
            aria-pressed={key===tab} onClick={()=>open(key)}>{title}</button>)}
        </div>
        <IconButton label="Actualizar datos" onClick={()=>refresh(v=>v+1)}><RefreshCw size={16}/></IconButton>
      </div>
      <Section key={tab+version} {...{tab,phone,request,reset}}/>
    </div>
  </Modal>
}
