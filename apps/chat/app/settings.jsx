import {useState} from 'react';
import { Settings2, Sparkles, Activity, CircleCheck, CircleAlert } from 'lucide-react';
import {money,Modal,Busy,timeOf} from './shared';

export function Usage({data,open}) {
  const {usage:u,settings:s} = data;
  return <button className="meter" onClick={open}>
    <span className="row"><strong><Sparkles size={16}/> Consumo IA</strong><Settings2 size={16}/></span>
    <span className="bar"><i style={{width:Math.min(100,100*u.calls/u.limit)+'%'}}/></span>
    <span className="row"><small>{u.calls} de {u.limit} consultas</small>
    <small>{s.budget?money(u.spent):'IA apagada'}</small></span>
  </button>;
}
function Connections({phone,run,busy,error}){
  const [report,setReport]=useState(null);
  const checking=busy==='connections';
  function check(){
    setReport(null);
    run('connections',{phone},setReport);
  }
  return <section className="checks">
    <button type="button" className="outline wide" disabled={!!busy} onClick={check}>
      {checking?<Busy/>:<Activity size={16}/>}{checking?'Verificando…':'Verificar conexiones'}
    </button>
    <div aria-live="polite">
      {error && <p className="alert">{error}</p>}
      {report && [['device','Dispositivo GOWA'],['chat','Lectura del chat'],['openai','OpenAI'],['erp','ERP · Melinka y Bodega Central']].filter(([id])=>report[id]).map(([id,label])=>
        <div key={id} className="check-result">
          {report[id].ok?<CircleCheck size={16} aria-label="Correcto"/>:<CircleAlert size={16} aria-label="Revisar" className="warning"/>}
          <div><strong>{label}</strong><p>{report[id].detail}</p></div>
        </div>)}
    </div>
    <small>{report?'Revisión de las '+timeOf(report.checked_at)+'. Para probar la generación, pide un borrador en Copiloto.':
      'Revisa WhatsApp, OpenAI y el catálogo del ERP sin enviar mensajes ni generar respuestas.'}</small>
  </section>;
}
export function Settings({data,phone,close,run,busy,error}) {
  const {settings,usage:u} = data;
  const [prompt,setPrompt]=useState(settings.prompt);
  const [cents,setCents]=useState(settings.budget/10000);
  return <Modal title="Asistente y consumo" description={!data.preview && data.release} close={close}>
    {!data.preview && <Connections phone={phone} run={run} busy={busy} error={error}/>}
    <form onSubmit={e=>{e.preventDefault(); run('settings',{prompt:prompt.trim(),cents:Number(cents)},close)}}>
      <div className="box">
        <div className="row"><strong>{data.model}</strong><small>{data.preview?'Simulación':data.ai_configured?'Clave configurada':'Sin clave de OpenAI'}</small></div>
        <div className="row"><span>Consultas este mes</span><b>{u.calls} / {u.limit}</b></div>
        <div className="row"><span>Tokens de entrada / salida</span><b>{u.inputs} / {u.outputs}</b></div>
        <div className="row"><span>Gasto estimado con reservas</span><b>{money(u.spent)}</b></div>
        <small>Reservado {money(u.held)} · Último modelo informado por la API{u.model?' · '+u.model:' pendiente'}</small>
      </div>
      <label>Presupuesto mensual del piloto
        <div className="row"><input min="0" max="100" type="range" value={cents} onChange={e=>setCents(e.target.value)}/><b>{money(cents*10000)}</b></div>
      </label>
      <small>El primer límite que se alcance detiene las consultas. Con US$0 se vuelve a Manual. Esta estimación solo cubre esta aplicación.</small>
      <label>Instrucciones comerciales
        <textarea required maxLength={1500} value={prompt} rows={5} onChange={e=>setPrompt(e.target.value)}/>
      </label>
      <small>{data.erp_configured
        ? 'La IA interpreta pedidos y preguntas abiertas. Para recomendar, recibe la pregunta y sabe si hay una lista u opciones visibles. Las facturas, los precios y el stock se revisan localmente.'
        : 'Se usan hasta seis mensajes por consulta.'} Las notas internas se quedan en la bandeja.</small>
      {data.preview && error && <p className="alert">{error}</p>}
      <button className="primary" disabled={busy || !prompt.trim()}>{busy?<Busy/>:null}Guardar cambios</button>
    </form>
  </Modal>
}
