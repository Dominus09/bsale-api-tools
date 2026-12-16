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
