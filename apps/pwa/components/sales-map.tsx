"use client"
import {useEffect,useRef,useState} from "react"
import type {SalesAgendaClient} from "@/lib/api"
import "maplibre-gl/dist/maplibre-gl.css"

export function SalesMap({rows,select}:{rows:SalesAgendaClient[];select:(id:number)=>void}){
  const box=useRef<HTMLDivElement>(null)
  const [failed,fail]=useState(false)
  const points=rows.filter(c=>c.attention_type==="terreno"&&c.latitude!=null&&c.longitude!=null)
  const key=JSON.stringify(points.map(c=>[c.client_bsale_id,c.latitude,c.longitude,c.attention?.status]))
  useEffect(()=>{
    if(!box.current||!points.length)return
    let active=true
    let clear=()=>{}
    fail(false)
    void import("maplibre-gl").then(m=>{
      if(!box.current||!active)return
      const map=new m.Map({container:box.current,style:{version:8,sources:{base:{type:"raster",
        tiles:["https://tile.openstreetmap.org/{z}/{x}/{y}.png"],tileSize:256,maxzoom:19,
        attribution:'© <a href="https://www.openstreetmap.org/copyright">OpenStreetMap contributors</a>'}},
        layers:[{id:"base",type:"raster",source:"base"}]}})
      clear=()=>map.remove()
      const bounds=new m.LngLatBounds()
      points.forEach(c=>{
        const pos:[number,number]=[c.longitude!,c.latitude!]
        bounds.extend(pos)
        const pin=document.createElement("button")
        pin.textContent=String(c.position)
        pin.setAttribute("aria-label",c.display_name)
        pin.style.background=c.attention?.status==="done"?"#096844":c.attention?"#72520a":"#a31636"
        pin.onclick=()=>select(c.client_bsale_id)
        new m.Marker({element:pin}).setLngLat(pos).addTo(map)
      })
      map.fitBounds(bounds,{padding:44,maxZoom:15,duration:0})
      map.on("error",()=>{if(active)fail(true)})
    }).catch(()=>{if(active)fail(true)})
    return ()=>{active=false;clear()}
  },[key])
  return <><p>{points.length} ubicaciones de terreno · Toca el número para abrir la ficha.</p>
    {failed&&<p>Mapa no disponible. Usa el listado.</p>}
    {!!points.length&&<div ref={box} style={{height:340,borderRadius:14}}/>}</>
}
