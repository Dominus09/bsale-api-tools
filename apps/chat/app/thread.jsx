import { useEffect, useLayoutEffect, useRef, useState, Fragment } from 'react';
import { Sparkles, ArrowLeft, Zap, Send, Check, CircleCheck, RotateCcw, Calculator,
  PanelRight, MessageCircle, ArrowDown, StickyNote, Clock3, X } from 'lucide-react';
import { day,timeOf, modes, IconButton, last, Customer, Modal, Busy, MessageText } from './shared';
import Quote from './quote';

const quick = [
  ['Saludo','¡Hola! Te escribo de Distribuidora La Quillotana. ¿Me compartes el RUT de tu negocio para preparar tu cotización?'],
  ['Despacho','Los despachos a Melinka suelen ser jueves o viernes. La fecha exacta está por confirmar.'],
  ['Pedir cantidades','¿Me indicas los productos, formatos y cantidades que necesitas para revisar la cotización?'],
  ['Ofrecer total','¿Te doy el total de la cotización o quieres agregar otro producto?'],
];
const checkoutStages = {
  rut:'Esperando RUT', handoff:'Atención del equipo', select:'Eligiendo presentación', add:'Agregando productos',
  confirm:'Esperando confirmación', total:'Total calculado', review:'Producto por revisar',
};

function CheckoutSummary({checkout}) {
  const {verified, count, stage, lines}=checkout;
  return <section className="checkout" aria-label="Cotización">
    <div className="row">
      <h4><Calculator/>Cotización</h4>
      <small>{count} {count===1?'línea':'líneas'}</small>
    </div>
    <strong>{checkoutStages[stage]}</strong>
    {stage==='handoff' ? <small>Lista para revisar con ventas</small> :
    checkout.pilot===true ? <small><b>Piloto por RUT · Datos reales</b></small> :
    checkout.demo===true ? <>
      <small><b>Demo · Compras ficticias</b></small>
      <small>Para salir, envía <b>!prueba salir</b></small>
    </> : <small className={verified===true?'verified':''}>
      {verified===true?'Cliente verificado':verified===false?'Sin personalización':'Verificación pendiente'}
    </small>}
    {!!lines?.length && <ol className="checkout-lines" aria-label="Productos de la cotización">
      {lines.map(({name,amount,pending},index)=><li key={index}>
        <div className="checkout-item">
          <span>{name}</span>
          {amount && <b>{amount}</b>}
        </div>
        {(pending || !amount) && <span className="checkout-pending">
          <Clock3 size={12} aria-hidden="true"/>{amount?'Por revisar':'Falta cantidad'}
        </span>}
      </li>)}
    </ol>}
  </section>;
}

export function Details({c,close,run,busy,insert}) {
  const [note,setNote]=useState(c.note);
  const [edited,setEdited]=useState(false);
  useEffect(()=>{ if(!edited)setNote(c.note) },[c.note,edited]);
  const done=c.status==='resolved';
  return <aside className="details">
    <div className="row"><h3>Detalles del chat</h3><IconButton label="Ocultar detalles" onClick={close}><X size={18}/></IconButton></div>
    <div className="info">
      <div className="row"><span>Estado</span><span className={'tag '+(done?'done':'pending')}>{done?<CircleCheck/>:<Clock3/>}{done?'Resuelto':'Pendiente'}</span></div>
      <div className="row"><span>Canal</span><strong>WhatsApp</strong></div>
      <div className="row"><span>Ruta</span><strong>Melinka</strong></div>
      <button className="outline wide" disabled={busy} onClick={()=>run('contact',{phone:c.phone,status:done?'open':'resolved'})}>
        {done?<RotateCcw/>:<CircleCheck/>}{done?'Reabrir chat':'Marcar como resuelto'}
      </button>
    </div>
    {c.checkout && <CheckoutSummary checkout={c.checkout}/>}
    <section>
      <h4><Zap/>Respuestas rápidas</h4>
      <div className="templates">{quick.map(([name,body])=><button key={name} title={body} onClick={()=>insert(body)}>{name}</button>)}</div>
      <small>Se insertan para editar. Sin IA.</small>
    </section>
    <section>
      <h4><StickyNote/>Nota interna</h4>
      <textarea rows={4} aria-label="Nota interna" placeholder="Agrega una nota para el equipo…" maxLength={1000}
        value={note} onChange={e=>{setEdited(true);setNote(e.target.value)}}/>
      {note!==c.note ? <button className="text-button" disabled={busy}
        onClick={()=>run('contact',{phone:c.phone,note},()=>setEdited(false))}>Guardar nota</button> :
        <small>Solo visible para el equipo.</small>}
    </section>
    <div className="footnote">Piloto privado · Solo se reciben textos que comienzan con <b>!prueba</b> desde los números autorizados.</div>
  </aside>;
}

function History({c}) {
  const area=useRef(null), sticky=useRef(true);
  const [more,setMore]=useState(false);
  const scroll=()=>{area.current.scrollTop=area.current.scrollHeight; setMore(false)};
  const m=last(c);
  useEffect(()=>{ if (sticky.current || m?.outgoing) scroll(); else setMore(true) },[m?.seq]);
  return <div className="history"><div className="scroll" role="log" aria-label="Mensajes" ref={area} onScroll={e=>{
      const d=e.currentTarget;
      sticky.current=d.scrollHeight-d.clientHeight-d.scrollTop<55;
      if(sticky.current)setMore(false)
    }}>
    {!m ? <div className="welcome"><div><MessageCircle/></div><h2>Inicia la conversación</h2>
      <p>Escribe un saludo o usa una respuesta rápida. Para recibir la prueba, pide que te respondan desde WhatsApp con <b>!prueba</b> seguido de un espacio y la consulta.</p>
    </div> : c.messages.map((msg,i)=>{
      const previous=c.messages[i-1];
      const date=day(msg.ts);
      const divider=!previous || day(previous.ts)!==date;
      return <Fragment key={msg.seq}>
        {divider && <div className="date">{date}</div>}
        <div className={'bubble'+(msg.outgoing?' sent':'')+(!divider && msg.outgoing===previous.outgoing?' grouped':'')}>
          {msg.author==='ai' && <span className="sender"><Sparkles size={13}/>Luna</span>}
          {msg.author==='erp' && <span className="sender"><Calculator size={13}/>Cotizador Melinka</span>}
          {msg.outgoing ? <MessageText body={msg.body} author={msg.author}/> : msg.body}<span className="stamp">{timeOf(msg.ts)}{msg.outgoing?<Check aria-label="Aceptado por GOWA" size={14}/>:null}</span>
        </div>
      </Fragment>
    })}
  </div>{more && <button className="more" onClick={scroll}><ArrowDown/>Nuevos mensajes</button>}</div>;
}

export default function Thread({c,data,back,run,busy,details,toggle,draft,setDraft,offline,error}) {
  const input=useRef(null), sendKey=useRef(null);
  const [auto,confirm]=useState(false);
  const [suggestion,setSuggestion]=useState(null);
  const m=last(c);
  const [quickOpen,setQuickOpen]=useState(false);
  const [quoting,setQuoting]=useState(false);
  const focusQuote=useRef(false);
  // Thread is keyed by phone. A contact switch unmounts this selection.
  const [quoteSelection,setQuoteSelection]=useState(null);
  useEffect(()=>{
    if(c.status==='resolved'){
      setQuoteSelection(null);
      setQuoting(false)
    }
  },[c.status]);
  const quoteBlock=offline?'Sin conexión con la bandeja.':!data.erp_configured?'Falta configurar la conexión al ERP.':
    c.mode==='auto'?'Cambia a Manual o Copiloto para cotizar.':'';
  function addQuote(text,selection){
    if(c.status==='open')setQuoteSelection(selection);
    focusQuote.current=true;
    setDraft(text);
    setQuoting(false)
  }
  useLayoutEffect(()=>{
    // Place the caret in the same render as the inserted quote. A later frame
    // could overwrite a new selection made by the operator on a slow phone.
    if(!quoting && focusQuote.current){
      focusQuote.current=false;
      input.current?.focus();
      input.current?.setSelectionRange(draft.length,draft.length)
    }
  },[quoting,draft]);
  const editMode=mode=>run('contact',{phone:c.phone,mode},()=>confirm(false));
  const insert=body=>{
    setQuickOpen(false);
    setDraft((draft?draft.trimEnd()+' ':'')+body);
    input.current?.focus()
  };
  const canAsk=c.mode==='copilot' && m && !m.outgoing && c.status==='open';
  const u=data.usage;
  const limit=u.calls>=u.limit || u.spent+u.reserve>data.settings.budget;
  const ready=canAsk && c.draft;
  const show=ready && suggestion===m.seq;
  function suggest(){
    if(ready)setSuggestion(m.seq);
    else run('suggest',{phone:c.phone,source:m.seq},()=>setSuggestion(m.seq))
  }
  function send(){
    const body=draft.trim();
    if(offline || busy || !body || draft.length>2000)return;
    if (sendKey.current?.body!==body) sendKey.current={body,request_id:crypto.randomUUID()};
    run('send',{phone:c.phone,...sendKey.current},()=>{
      setDraft('');sendKey.current=null;
      input.current?.focus()
    });
  }
  useEffect(()=>{
    const area=input.current;
    area.style.height='auto';area.style.height=Math.min(122,area.scrollHeight)+'px'
  },[draft]);
  return <>
    <div className="thread">
      <div className="thread-head">
        <div className="who">
          <button className="back icon" aria-label="Volver a bandeja" onClick={back}><ArrowLeft/></button>
          <Customer contact={c}/>
          <IconButton label="Detalles del chat" aria-pressed={details} onClick={toggle}><PanelRight size={19}/></IconButton>
        </div>
        <div className="modes">
          {modes.map(([value,label,Icon,hint])=><button key={value} disabled={busy||offline} aria-pressed={value===c.mode} title={hint}
            onClick={()=>{if(c.mode!==value){if(value==='auto')confirm(true);else editMode(value)}}}><Icon size={15}/>{label}</button>)}
        </div>
      </div>
      {(offline || c.sync_error || c.issue) && <div role="alert" className="alert">{offline?'Sin conexión con la bandeja. Intentando recuperar…':c.sync_error || c.issue}</div>}
      {c.mode==='auto' && <div className="alert takeover">
        <span>Respuestas automáticas activas</span>
        <button type="button" disabled={!!busy || offline} title="Pasar este chat a Manual"
          onClick={()=>run('contact',{phone:c.phone,mode:'manual'},()=>input.current?.focus())}>Tomar chat</button>
      </div>}
      <History c={c}/>
      <div className="composer">
        {show && <div className="suggestion"><div className="row"><h4>{c.erp_draft
          ? <><Calculator/>{c.interpreted?'Luna · Cotizador ERP':'Cotizador · Sin consumo de IA'}</>
          : <><Sparkles/>Borrador de Luna</>}</h4>
          <IconButton label="Ocultar borrador" onClick={()=>setSuggestion(null)}><X size={17}/></IconButton></div>
          <p><MessageText body={c.draft}/></p><button className="text-button" onClick={()=>{insert(c.draft);setSuggestion(null)}}>{draft?'Añadir al mensaje':'Usar borrador'}</button></div>}
        <div className="tools">
          {canAsk && !show ? <button className="ai" disabled={busy || offline || (!ready && (c.attempted || (limit && !data.erp_configured)))}
             onClick={suggest}>{busy==='suggest'?<Busy/>:<Sparkles size={15}/>}{ready?'Ver borrador':c.attempted?'Consulta registrada':limit?(data.erp_configured?'Consultar ERP':'Límite de IA'):'Sugerir con Luna'}</button>
          : <small>{c.mode==='manual'?'Manual · Sin consumo de IA':c.mode==='auto'?'Luna responde a los mensajes de prueba':show?'Revisa la sugerencia antes de enviar':'Copiloto · Esperando una consulta'}</small>}
          <div className="reply-tools">
            {!data.preview && <button className="quote-open" aria-haspopup="dialog" disabled={!!busy || !!quoteBlock}
              title={quoteBlock || 'Consultar precios y stock en el ERP sin usar IA'}
              onClick={()=>{setQuickOpen(false);setQuoting(true)}}><Calculator size={15}/>Cotizar</button>}
            <button className="quick" aria-label="Respuestas rápidas" title="Respuestas rápidas" aria-expanded={quickOpen}
              onClick={()=>setQuickOpen(!quickOpen)}><Zap size={14}/><span>Respuestas rápidas</span></button>
          </div>
        </div>
        {quickOpen && <div className="templates">{quick.map(([label,value])=><button key={label} onClick={()=>insert(value)}>{label}</button>)}</div>}
        <div className="input">
          <textarea aria-label="Mensaje" ref={input} rows={1} value={draft} maxLength={2000} disabled={busy==='send'}
           placeholder="Escribe un mensaje…" onChange={e=>setDraft(e.target.value)} onKeyDown={e=>{
             if(e.key==='Enter' && !e.shiftKey && !e.nativeEvent.isComposing && window.matchMedia('(pointer:fine)').matches){ e.preventDefault();send() }
           }}/>
          <button className="primary send" title="Enviar mensaje" aria-label="Enviar mensaje" disabled={offline||busy||!draft.trim()||draft.length>2000}
            onClick={send}>{busy==='send'?<Busy/>:<Send size={18}/>}</button>
        </div>
        {draft.length>1800 && <small>{draft.length} / 2000 caracteres</small>}
      </div>
    </div>
    {details && <><button onClick={toggle} aria-label="Cerrar panel" className="scrim"/>
      <Details c={c} run={run} busy={busy} close={toggle} insert={body=>{insert(body); if(innerWidth<=1120)toggle()}}/></>}
    {quoting && !data.preview && <Quote phone={c.phone} draft={draft} insert={addQuote} close={()=>setQuoting(false)}
      previous={quoteSelection} clearPrevious={()=>setQuoteSelection(null)}
      run={run} busy={busy} error={error} blocked={quoteBlock}/>}
    {auto && <Modal title="Activar respuestas automáticas" close={()=>confirm(false)}>
      <p>{data.preview?'En esta vista solo se simula el cambio de modo.': 'Luna enviará mensajes reales por WhatsApp.'} Solo responderá a {c.name} cuando escriba un texto nuevo con el prefijo <b>!prueba</b>.</p>
      <p>{data.erp_configured
        ? 'Para interpretar pedidos, Luna recibe la última solicitud y un resumen breve del pedido. El ERP calcula los precios y revisa el stock.'
        : 'Se enviarán hasta seis mensajes a OpenAI por consulta.'}</p>
      <p>Verifica que el bot anterior esté detenido para evitar respuestas dobles.</p>
      <div className="actions"><button className="outline" onClick={()=>confirm(false)}>Cancelar</button>
        <button className="primary" disabled={busy} onClick={()=>{confirm(false);editMode('auto')}}>Activar automático</button></div>
    </Modal>}
  </>;
}
