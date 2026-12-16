import test from 'node:test'
import assert from 'node:assert/strict'
import {available,price,santiagoDay,units,decide,localPortfolio,fold} from './sales-field.ts'
const p={route_price:710,island_price:970,route_net:596,island_net:null,available:0,api_fetched_at:"2026-12-15T12:00:00Z"}
test('Lista por cliente sin sustitución de precio faltante',()=>{
 assert.equal(price(p,true,true),null)
 assert.equal(price(p,false,true),596)
 assert.equal(price(p,true,false),970)
 assert.equal(price(p,false,false),710)
})
test('Stock desconocido se distingue de cero y caduca',()=>{
 assert.equal(available(p,Date.parse(p.api_fetched_at)),0)
 assert.equal(available(p,Date.parse(p.api_fetched_at)+7200001),null)
 assert.equal(available({...p,api_fetched_at:null},Date.now()),null)
 assert.equal(units(20435,24),'851 cajas + 11 un.')
 assert.equal(units(7,24),'7 un.')
 assert.equal(units(24,24),'1 caja')
})
test('Jornada de Chile y exclusión de pendientes ajenos',()=>{
 const date=santiagoDay(new Date("2026-12-16T02:59Z"))
 assert.equal(date,'2026-12-15')
 const day={date,seller:{code:'a'},journey:{id:5},attention_enabled:true,items:[{client_bsale_id:8}]}
 const v={date,seller:'a',journey:5,client:8,status:'done'}
 assert.equal(decide(v,day),'send')
 for(const change of [{date:'2026-12-16'},{journey:6},{seller:'b'},{client:20}]){
   assert.equal(decide({...v,...change},day),'review')
 }
 day.items[0].attention={status:'done'}
 assert.equal(decide(v,day),'confirmed')
 assert.equal(decide({...v,status:'not_done'},day),'review')
})
test('Recuperación local respeta cobertura, tildes y días',()=>{
 const data={coverage:{comparison_complete:false},recovery_days:30,items:[29,null,31,90].map(n=>({city:'Quellón',days_without_purchase:n}))}
 assert.equal(fold(' QUELLÓN '),'quellon')
 assert.deepEqual(localPortfolio(data,'inactive','quellon',0,'oldest').items.map(c=>c.days_without_purchase),[90,31])
 assert.throws(()=>localPortfolio(data,'all','',0,'drop'))
})

import {draftSummary} from './sales-field.ts'
test("Borrador por variante y lista, sin ocultar faltantes ni sumar un total incompleto",()=>{
 const a={...p,id:1,available:12}, b={...p,id:2,available:10,route_price:200}
 const now=Date.parse(p.api_fetched_at)
 const lines=[{id:1,count:12},{id:2,count:11}]
 const route=draftSummary(lines,[a,b],false,false,now)
 assert.equal(route.total,10720)
 assert.equal(route.rows[0].warning,"")
 assert.match(route.rows[1].warning,/insuficiente/)
 assert.equal(draftSummary(lines,[a,b],true,false,now).total,22310)
 assert.equal(draftSummary(lines,[a,b],true,true,now).total,null)
 assert.equal(draftSummary(lines,[a],false,false,now).total,null)
 assert.match(draftSummary(lines,[a,b],false,false,now+7200001).rows[0].warning,/confirmar/)
})
