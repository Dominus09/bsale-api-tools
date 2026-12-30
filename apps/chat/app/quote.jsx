import {useEffect, useRef, useState} from 'react';
import {ArrowLeft, Calculator, ChevronRight, CircleAlert, CircleCheck, FilePlus2,
  Minus, PackageSearch, Plus, Search} from 'lucide-react';
import {Busy, Modal, timeOf} from './shared';

const pesos = new Intl.NumberFormat('es-CL', {style:'currency',currency:'CLP',maximumFractionDigits:2});
const number = n=>n.toLocaleString('es-CL');
const gcd = (a,b)=>b ? gcd(b,a%b) : a;

function Product({item}) {
  const {name,type,barcode,price,stock,sec}=item;
  return <span className="product-info">
    <strong>{name}</strong>
    <small>{[type,sec ? `Caja de ${number(sec)}` : '',barcode].filter(Boolean).join(' · ')}</small>
    <span className="product-values">
      <b>{price==null ? 'Precio por confirmar' : pesos.format(price)+' / un.'}</b>
      <span className={'tag '+(stock>0?'done':'pending')}>Stock BC {stock==null?'sin dato':number(stock)+' un.'}</span>
    </span>
  </span>;
}

function Quantity({item,phone,draft,insert,back,run,busy,blocked,error}) {
  const [unit,setUnit]=useState(item.sec?'box':'unit');
  const multiple=item.step || 1;
  // A whole number of boxes must also meet the ERP's unit increment.
  const boxStep=item.sec ? multiple/gcd(multiple,item.sec) : 1;
  const step=unit==='box' ? boxStep : multiple;
  const [amount,setAmount]=useState(String(step));
  const [result,setResult]=useState(null);
  const [requested,setRequested]=useState(false);
  const field=useRef(null);
  const review=useRef(null);
  const quantity=Number(amount);
  const valid=/^\d{1,4}$/.test(amount) && quantity>=1 && quantity%step===0;
  const units=quantity*(unit==='box'?item.sec:1);
  const label=unit==='box'?'cajas':'unidades';
  const disabled=!!busy || !!blocked;
  const text=result && (draft ? draft+'\n\n' : '')+result.body;
  const over=text && text.length>2000;
  function change(next,qty){
    setRequested(false);
    setResult(null);
    setUnit(next);
    setAmount(qty)
  }
  function check(e){
    e.preventDefault();
    if(disabled || !valid)return;
    setRequested(true);
    run('quote',{phone,variant:item.id,quantity,unit},setResult)
  }
  useEffect(()=>{
    if(result)review.current?.focus();
    else field.current?.focus()
  },[result]);
  return <>
    <button type="button" className="text-button quote-back" disabled={!!busy} onClick={back}>
      <ArrowLeft size={15}/>Cambiar producto
    </button>
    {result ? <>
      <div className="quote-review" role="status" ref={review} tabIndex={-1}>
        <div className="row">
          <strong className={result.available?'confirmed':'unconfirmed'}>
            {result.available?<CircleCheck size={17}/>:<CircleAlert size={17}/>}
            {result.available?'Disponible':'Por confirmar'}
          </strong>
          <small>ERP · {timeOf(result.checked_at)}</small>
        </div>
        {result.available && result.total!=null && <div className="quote-total row">
          <span>{number(result.units)} un. · Con impuestos</span>
          <strong>{pesos.format(result.total)}</strong>
        </div>}
        <small>Stock BC al verificar · {result.stock==null?'Sin dato':number(result.stock)+' un.'}</small>
        <p>{result.body.split('\n').map((line,i)=><span key={i}>{i>0?'\n':''}
          {line.startsWith('*') && line.endsWith('*')?<b>{line.slice(1,-1)}</b>:line}</span>)}</p>
      </div>
      {over ? <div className="alert" role="alert">El mensaje superaría los 2.000 caracteres. Acorta tu borrador antes de agregar la cotización.</div> :
        <small>Se agregará al {draft?'final de tu borrador':'mensaje'}. Puedes editarlo antes de enviarlo.</small>}
      <div className="actions">
        <button className="outline" onClick={()=>change(unit,amount)}>Ajustar</button>
        <button className="primary" disabled={disabled || over} onClick={()=>insert(text)}><FilePlus2 size={16}/>Insertar en mensaje</button>
      </div>
    </> : <form onSubmit={check}>
      <div className="quote-selected"><Product item={item}/></div>
      {item.sec && <div className="quote-units" role="group" aria-label="Formato de venta">
        <button type="button" aria-pressed={unit==='box'} disabled={disabled}
          onClick={()=>unit!=='box' && change('box',String(boxStep))}>Cajas de {number(item.sec)}</button>
        <button type="button" aria-pressed={unit==='unit'} disabled={disabled}
          onClick={()=>unit!=='unit' && change('unit',String(multiple))}>Unidades</button>
      </div>}
      <div className="quote-amount row">
        <label htmlFor="quote-quantity">Cantidad de {label}</label>
        <div>
          <button type="button" aria-label="Disminuir cantidad" disabled={disabled || !valid || quantity<=step}
            onClick={()=>change(unit,String(quantity-step))}><Minus size={16}/></button>
          <input id="quote-quantity" ref={field} type="text" inputMode="numeric" autoComplete="off"
            value={amount} disabled={disabled} aria-invalid={!valid} aria-describedby="quote-hint"
            onFocus={e=>e.target.select()} onChange={e=>change(unit,e.target.value)}/>
          <button type="button" aria-label="Aumentar cantidad" disabled={disabled || !valid || quantity+step>9999}
            onClick={()=>change(unit,String(quantity+step))}><Plus size={16}/></button>
        </div>
      </div>
      <small id="quote-hint" aria-live="polite">
        {!valid ? 'Ingresa una cantidad entera entre 1 y 9.999.' :
          number(units)+(units===1?' unidad':' unidades')+' en total.'}
        {step>1 && ' Usa múltiplos de '+number(step)+'.'}
      </small>
      {requested && error && <div role="alert" className="alert">{error}</div>}
      <button className="primary" disabled={disabled || !valid}>
        {busy==='quote'?<><Busy/>Verificando en el ERP…</>:<><Calculator size={16}/>Verificar precio y stock</>}
      </button>
    </form>}
  </>;
}

export default function Quote({phone,draft,insert,close,run,busy,error,blocked}) {
  const field=useRef(null);
  const results=useRef(null);
  const [query,setQuery]=useState('');
  const [catalog,setCatalog]=useState(null);
  const [item,setItem]=useState(null);
  const [requested,setRequested]=useState(false);
  const disabled=!!busy || !!blocked;
  const valid=query.trim().length>=2;
  function search(e){
    e.preventDefault();
    if(disabled || !valid)return;
    setRequested(true);
    setCatalog(null);
    run('catalog',{phone,query:query.trim()},setCatalog)
  }
  useEffect(()=>{if(!item)field.current?.focus()},[item]);
  useEffect(()=>{if(catalog)results.current?.querySelector('button')?.focus()},[catalog]);
  return <Modal title="Cotizar para Melinka" close={close}>
    <div className="quote">
      {blocked && <div role="alert" className="alert">{blocked}</div>}
      {item ? <Quantity item={item} phone={phone} draft={draft} insert={insert} run={run} busy={busy}
        blocked={blocked} error={error} back={()=>{setItem(null);setRequested(false)}}/> : <>
        <form onSubmit={search}>
          <label htmlFor="quote-query">Nombre o código de barras</label>
          <div className="quote-search">
            <input type="search" id="quote-query" ref={field} placeholder="Ej. Cristal 470" minLength={2} maxLength={80}
              autoComplete="off" value={query} disabled={disabled}
              onChange={e=>{setQuery(e.target.value);setCatalog(null);setRequested(false)}}/>
            <button className="primary" disabled={!valid || disabled}>
              {busy==='catalog'?<Busy/>:<Search size={16}/>}Buscar
            </button>
          </div>
        </form>
        {requested && error && <div role="alert" className="alert">{error}</div>}
        <div role="status" className="quote-meta">
          {busy==='catalog'? 'Buscando en el ERP…' : catalog ?
            <><b>{catalog.count>catalog.items.length ? 'Primeros 30 resultados. Precisa la búsqueda.' : catalog.items.length ? 'Elige el producto y formato' : 'Sin coincidencias'}</b>
              <span>ERP · {timeOf(catalog.checked_at)}</span></> :
            query && !valid ? 'Escribe al menos dos caracteres.' : 'Precios con impuestos incluidos · Consulta al ERP sin IA'}
        </div>
        {catalog && (catalog.items.length ? <div ref={results} className="quote-results">
          {catalog.items.map(product=><button key={product.id} disabled={disabled} onClick={()=>setItem(product)}>
            <Product item={product}/><ChevronRight size={17}/>
          </button>)}
        </div> : <div className="empty"><PackageSearch size={26}/>Prueba con otro nombre o revisa el código de barras.</div>)}
      </>}
    </div>
  </Modal>;
}
