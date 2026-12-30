import {useEffect, useRef, useState} from 'react';
import {ArrowLeft, Calculator, ChevronRight, CircleAlert, CircleCheck, FilePlus2,
  Minus, PackageSearch, Pencil, Plus, Search, ShoppingBasket, Trash2} from 'lucide-react';
import {Busy, Modal, timeOf} from './shared';
import './quote-cart.css';

const MAX_LINES=8;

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

function Lines({lines,disabled,edit,remove}) {
  return <section className="cart" aria-label="Productos de la cotización">
    <div className="row">
      <h4><ShoppingBasket/>{edit?'Tu cotización':'Última cotización'}</h4>
      <small aria-live="polite">{lines.length} de {MAX_LINES} productos</small>
    </div>
    <ol>{lines.map(({item,quantity,unit})=><li key={item.id}>
      <div>
        <b>{item.name}</b>
        <small>{number(quantity)} {unit==='box' ? (quantity===1?'caja':'cajas')+' de '+number(item.sec) :
          quantity===1?'unidad':'unidades'}{item.barcode?' · '+item.barcode:''}</small>
      </div>
      {edit && <button type="button" aria-label={'Editar '+item.name} title="Editar cantidad" disabled={disabled}
        onClick={()=>edit(item)}><Pencil size={16}/></button>}
      {remove && <button type="button" aria-label={'Quitar '+item.name} title="Quitar producto" disabled={disabled}
        onClick={()=>remove(item.id)}><Trash2 size={16}/></button>}
    </li>)}</ol>
  </section>;
}

function Review({result,draft,insert,disabled,adjust,add}) {
  const review=useRef(null);
  const [final,setFinal]=useState(false);
  useEffect(()=>{review.current?.focus()},[]);
  const multi=!!result.lines;
  const complete=result.available && result.total!=null;
  const canPreview=complete && !!result.preview_body?.trim();
  const preview=canPreview && !final;
  const body=preview ? result.preview_body : result.body;
  const text=(draft ? draft+'\n\n' : '')+body;
  const over=text.length>2000;
  return <>
      <div className="quote-review" ref={review} tabIndex={-1}>
        <div className="row">
          <strong className={result.available?'confirmed':'unconfirmed'}>
            {result.available?<CircleCheck size={17}/>:<CircleAlert size={17}/>}
            {result.available?'Disponible':'Por confirmar'}
          </strong>
          <small>ERP · {timeOf(result.checked_at)}</small>
        </div>
        {complete && <div className="quote-total row">
          <span>{preview && 'Total interno · '}{multi?result.lines.length+(result.lines.length===1?' producto':' productos'):number(result.units)+' un.'} · Con impuestos</span>
          <strong>{pesos.format(result.total)}</strong>
        </div>}
        {multi ? <div className="cart-stock">
          <b>Stock en Bodega Central</b>
          {result.lines.map(line=><div key={line.variant}>
            <span>{line.name}</span>
            <small className={line.available?'confirmed':'unconfirmed'}>
              {line.available?<CircleCheck size={14}/>:<CircleAlert size={14}/>}
              {line.stock==null?'Sin dato':number(line.stock)+' un.'}
              {!line.available && ' · Revisar'}
            </small>
          </div>)}
        </div> : <small>Stock BC al verificar · {result.stock==null?'Sin dato':number(result.stock)+' un.'}</small>}
        {multi && !complete && <small className="unconfirmed">Revisa los productos marcados antes de cotizar. No hay un total confirmado.</small>}
        {canPreview && <div className="quote-units" role="group" aria-label="Texto para el cliente">
          <button type="button" disabled={disabled} aria-pressed={!final} onClick={()=>setFinal(false)}>Precio unitario</button>
          <button type="button" disabled={disabled} aria-pressed={final} onClick={()=>setFinal(true)}>Total final</button>
        </div>}
        <p role="status">{body.split('\n').map((line,i)=><span key={i}>{i>0?'\n':''}
          {line.startsWith('*') && line.endsWith('*')?<b>{line.slice(1,-1)}</b>:line}</span>)}</p>
      </div>
      {multi && !complete ? null : over ? <div className="alert" role="alert">El mensaje superaría los 2.000 caracteres. Acorta tu borrador antes de agregar la cotización.</div> :
        preview ? <small>Se insertarán los precios sin el total. Si el cliente lo pide, elige «Total final».</small> :
        <small>Se agregará al {draft?'final de tu borrador':'mensaje'}. Puedes editarlo antes de enviarlo.</small>}
      {add && <button type="button" className="text-button cart-add" disabled={disabled} onClick={add}>
        <Plus size={16}/>Agregar otro producto
      </button>}
      <div className="actions">
        <button className="outline" onClick={adjust}>Ajustar</button>
        <button className="primary" disabled={disabled || over || (multi && !complete)} onClick={()=>insert(text)}><FilePlus2 size={16}/>Insertar en mensaje</button>
      </div>
  </>;
}

function Quantity({item,lines,back,verify,save,busy,disabled,error,initial}) {
  const previous=lines.find(line=>line.item.id===item.id);
  const [unit,setUnit]=useState(initial?.unit || previous?.unit || (item.sec?'box':'unit'));
  const multiple=item.step || 1;
  // A whole number of boxes must also meet the ERP's unit increment.
  const boxStep=item.sec ? multiple/gcd(multiple,item.sec) : 1;
  const step=unit==='box' ? boxStep : multiple;
  const [amount,setAmount]=useState(String(initial?.quantity || previous?.quantity || step));
  const field=useRef(null);
  useEffect(()=>{field.current?.focus()},[]);
  const quantity=Number(amount);
  const valid=/^\d{1,4}$/.test(amount) && quantity>=1 && quantity%step===0;
  const units=quantity*(unit==='box'?item.sec:1);
  const label=unit==='box'?'cajas':'unidades';
  const selection={item,unit,quantity};
  const next=previous ? lines.map(line=>line===previous?selection:line) : [...lines,selection];
  function change(next,qty){
    setUnit(next);
    setAmount(qty)
  }
  function check(e){
    e.preventDefault();
    if(disabled || !valid)return;
    verify(next)
  }
  return <>
    <button type="button" className="text-button quote-back" disabled={!!busy} onClick={back}>
      <ArrowLeft size={15}/>{lines.length?'Volver a la cotización':'Cambiar producto'}
    </button>
    <form onSubmit={check}>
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
      {error && <div role="alert" className="alert">{error}</div>}
      <button className="primary" disabled={disabled || !valid}>
        {busy?<><Busy/>Verificando en el ERP…</>:<><Calculator size={16}/>{next.length>1?'Verificar '+next.length+' productos':'Verificar precio y stock'}</>}
      </button>
      <button type="button" className="outline" disabled={disabled || !valid}
        onClick={()=>save(next)}>
        {previous?<><CircleCheck size={16}/>Guardar cambios</>:<><Plus size={16}/>{next.length===MAX_LINES?'Agregar a la cotización':'Agregar otro producto'}</>}
      </button>
    </form>
  </>;
}

export default function Quote(props) {
  return <Cart key={props.phone} {...props}/>;
}

function Cart({phone,draft,insert,close,run,busy,error,blocked,previous,clearPrevious}) {
  const field=useRef(null);
  const results=useRef(null);
  const resume=useRef(null);
  const [query,setQuery]=useState('');
  const [catalog,setCatalog]=useState(null);
  const [item,setItem]=useState(null);
  const [requested,setRequested]=useState('');
  const [lines,setLines]=useState([]);
  const [single,setSingle]=useState(null);
  const [result,setResult]=useState(null);
  const full=lines.length>=MAX_LINES;
  const disabled=!!busy || !!blocked;
  const valid=query.trim().length>=2;
  function search(e){
    e.preventDefault();
    if(disabled || !valid)return;
    setRequested('catalog');
    setCatalog(null);
    run('catalog',{phone,query:query.trim()},setCatalog)
  }
  function choose(product) {
    setRequested('');
    setSingle(null);
    setItem(product)
  }
  function save(next) {
    setLines(next);
    setCatalog(null);
    setQuery('');
    choose(null)
  }
  function verify(next) {
    if(disabled)return;
    const items=next.map(({item,quantity,unit})=>({variant:item.id,quantity,unit}));
    setRequested('verify');
    if(!lines.length && next.length===1)run('quote',{phone,...items[0]},data=>{
      setItem(next[0].item);setSingle(next[0]);setResult(data)
    });
    else run('basket',{phone,items},data=>{save(next);setResult(data)})
  }
  function insertSelection(text){
    // Keep only what is needed to identify and edit the selection, never prices or stock.
    const selection=(single ? [single] : lines).map(({item:{id,name,barcode,type,sec,step},quantity,unit})=>
      ({item:{id,name,barcode,type,sec,step},quantity,unit}));
    insert(text,selection)
  }
  useEffect(()=>{if(!item && !result && !full)(resume.current || field.current)?.focus()},[item,result,full]);
  useEffect(()=>{if(catalog)results.current?.querySelector('button')?.focus()},[catalog]);
  return <Modal title="Cotizar para Melinka" close={close}>
    <div className="quote">
      {blocked && <div role="alert" className="alert">{blocked}</div>}
      {result ? <Review result={result} draft={draft} insert={insertSelection} disabled={disabled} adjust={()=>setResult(null)}
        add={single?()=>{save([single]);setResult(null)}:null}/> :
        item ? <Quantity item={item} initial={single} lines={lines} back={()=>choose(null)} verify={verify} save={save}
        busy={busy} disabled={disabled} error={requested==='verify'?error:''}/> : <>
        {previous && !lines.length && !query && <>
          <Lines lines={previous}/>
          {requested==='verify' && error && <div role="alert" className="alert">{error}</div>}
          <div className="actions">
            <button type="button" className="outline" disabled={disabled}
              onClick={()=>{clearPrevious();field.current?.focus()}}>Nueva cotización</button>
            <button type="button" className="primary" disabled={disabled} ref={resume} onClick={()=>verify(previous)}>
              {busy?<><Busy/>Verificando…</>:<><Calculator size={16}/>Volver a verificar</>}
            </button>
          </div>
        </>}
        {!full && <>
        <form onSubmit={search}>
          <label htmlFor="quote-query">Nombre o código de barras</label>
          <div className="quote-search">
            <input type="search" id="quote-query" ref={field} placeholder="Ej. Cristal 470" minLength={2} maxLength={80}
              autoComplete="off" value={query} disabled={disabled}
              onChange={e=>{setQuery(e.target.value);setCatalog(null);setRequested('')}}/>
            <button className="primary" disabled={!valid || disabled}>
              {busy==='catalog'?<Busy/>:<Search size={16}/>}Buscar
            </button>
          </div>
        </form>
        {requested==='catalog' && error && <div role="alert" className="alert">{error}</div>}
        <div role="status" className="quote-meta">
          {busy==='catalog'? 'Buscando en el ERP…' : catalog ?
            <><b>{catalog.count>catalog.items.length ? 'Primeros 30 resultados. Precisa la búsqueda.' : catalog.items.length ? 'Elige el producto y formato' : 'Sin coincidencias'}</b>
              <span>ERP · {timeOf(catalog.checked_at)}</span></> :
            query && !valid ? 'Escribe al menos dos caracteres.' : 'Precios con impuestos incluidos · Consulta al ERP sin IA'}
        </div>
        {catalog && (catalog.items.length ? <div ref={results} className="quote-results">
          {catalog.items.map(product=>{
            const saved=lines.find(line=>line.item.id===product.id);
            return <button key={product.id} disabled={disabled}
              onClick={()=>choose(saved?.item || product)}>
              <Product item={product}/>{saved?<span className="cart-edit">Editar</span>:<ChevronRight size={17}/>}
            </button>
          })}
        </div> : <div className="empty"><PackageSearch size={26}/>Prueba con otro nombre o revisa el código de barras.</div>)}
        </>}
        {!!lines.length && <>
          <Lines lines={lines} disabled={disabled} edit={choose}
            remove={id=>{setLines(lines.filter(line=>line.item.id!==id));setRequested('')}}/>
          {requested==='verify' && error && <div role="alert" className="alert">{error}</div>}
          <button type="button" className="primary" disabled={disabled} onClick={()=>verify(lines)}>
            {busy==='basket'?<><Busy/>Verificando en el ERP…</>:<><Calculator size={16}/>Verificar cotización</>}
          </button>
        </>}
      </>}
    </div>
  </Modal>;
}
