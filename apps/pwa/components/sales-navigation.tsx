"use client"
import {useState} from "react"

export const sections=[
  ["home","Inicio","Resumen de hoy","M3 10l9-7 9 7v11h-6v-7H9v7H3z"],
  ["agenda","Mi ruta","Visitas y mapa","M6 8a3 3 0 1 0 0-6 3 3 0 0 0 0 6zm12 14a3 3 0 1 0 0-6 3 3 0 0 0 0 6zM9 5h8a3.5 3.5 0 0 1 0 7H7a3.5 3.5 0 0 0 0 7h8"],
  ["calls","Llamadas","Contactos semanales","M4 3h4l2 5-3 2q2 5 7 7l2-3 5 2v4q0 2-4 1C10 20 4 14 3 7q-1-4 1-4z"],
  ["clients","Mi cartera","Fichas e historial","M9 12a4 4 0 1 0 0-8 4 4 0 0 0 0 8zM2 21v-1a7 6 0 0 1 14 0v1M16 4a4 4 0 0 1 0 8m2 3q4 1 4 6"],
  ["contacts","Verificar clientes","Teléfono y ubicación","M5 3h14v18H5zM8 9l2 2 5-5M8 16h8"],
  ["recover","Recuperar","Clientes sin compra reciente","M3 10a9 9 0 1 1 2 8M3 4v6h6m3-3v5l3 2"],
  ["orders","Pedidos","Propuestas y seguimiento","M3 3h2l3 12h11l2-9H6M9 21h.1M18 21h.1"],
  ["catalog","Catálogo","Precios y existencias","M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z"],
  ["negotiate","Negociar","Simular descuentos","M5 3h14v18H5zM8 7h8M8 11h1m3 0h.1m3 0h1M8 15h1m3 0h.1m3 0v3M8 18h1m3 0h.1"],
  ["offers","Estrategias","Descuentos y condiciones","M3 3h10l9 9-10 10-9-9zM8 7a1 1 0 1 0 .1 0"],
  ["focus","Foco semanal","Prioridades de venta","M12 2l3 6.5 7 1-5 5 1.2 7-6.2-3.4-6.2 3.4 1.2-7-5-5 7-1z"]
] as const
export type Screen=typeof sections[number][0]
export function SalesIcon({id}:{id:Screen}){
  return <svg aria-hidden="true" width="23" height="23" viewBox="0 0 24 24" stroke="currentColor" strokeWidth="1.75" fill="none" strokeLinejoin="round" strokeLinecap="round"><path d={sections.find(x=>x[0]===id)?.[3]}/></svg>
}
export function screenFromHash(){
  if(location.hash==="#negotiate")return "orders"
  return sections.find(x=>location.hash==="#"+x[0])?.[0]??"home"
}
export function SalesMenu({close}:{close:()=>void}){
  const [active]=useState(screenFromHash)
  return <nav aria-label="Vendedores">{["Mi jornada","Gestión comercial","Herramientas de venta"].map((title,i)=>
    <section key={title} className="drawer-section sales-drawer"><h3>{title}</h3>
      {sections.filter(([id])=>id!=="negotiate").slice([0,3,7][i],[3,7,undefined][i]).map(([id,label,help])=>
        <a key={id} href={"#"+id} aria-current={active===id?"page":undefined} onClick={()=>{close();window.dispatchEvent(new CustomEvent("sales:go",{detail:id}))}}>
          <SalesIcon id={id}/><span>{label}<small>{help}</small></span>
        </a>)}
    </section>)}</nav>
}
