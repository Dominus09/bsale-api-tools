import {useState} from 'react';
import { Settings2, Sparkles } from 'lucide-react';
import {money,Modal,Busy} from './shared';

export function Usage({data,open}) {
  const {usage:u,settings:s} = data;
  return <button className="meter" onClick={open}>
    <span className="row"><strong><Sparkles size={16}/> Consumo IA</strong><Settings2 size={16}/></span>
    <span className="bar"><i style={{width:Math.min(100,100*u.calls/u.limit)+'%'}}/></span>
    <span className="row"><small>{u.calls} de {u.limit} consultas</small>
    <small>{s.budget?money(u.spent):'IA apagada'}</small></span>
  </button>;
}
export function Settings({data,close,run,busy,error}) {
  const {settings,usage:u} = data;
  const [prompt,setPrompt]=useState(settings.prompt);
  const [cents,setCents]=useState(settings.budget/10000);
  return <Modal title="Asistente y consumo" close={close}>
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
      <small>Se usan hasta seis mensajes por consulta. Las notas internas se quedan en la bandeja.</small>
      {error && <p className="alert">{error}</p>}
      <button className="primary" disabled={busy || !prompt.trim()}>{busy?<Busy/>:null}Guardar cambios</button>
    </form>
  </Modal>
}
