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

test('Cartera offline distingue coordenadas y teléfono faltantes',()=>{
 const source={coverage:{comparison_complete:true},items:[
  {client_id:1,display_name:'A',no_geo:true,no_phone:false},
  {client_id:2,display_name:'B',no_geo:false,no_phone:true},
  {client_id:3,display_name:'C'}
 ]}
 assert.deepEqual(localPortfolio(source,'no_geo','',0,'oldest').items.map(x=>x.client_id),[1])
 assert.deepEqual(localPortfolio(source,'no_phone','',0,'oldest').items.map(x=>x.client_id),[2])
})

import {suggestedMix,salesWeek} from './sales-field.ts'
test('Mix de ruta respeta historial, vigencia, vendedor, precio y stock BC',()=>{
 const date='2026-12-15',now=Date.parse(p.api_fetched_at)
 const history=[1,2,3,4,5,6].map(variant_id=>({variant_id,purchases:3,product_type:'Bebidas'}))
 const profile={date,client:{client_id:1,city:'Quellón'},habitual:history,not_recent:[history[1]],coverage:{recent_complete:true}}
 const catalog={date,seller:'a',melinka:[],items:[1,2,3,4,5,6,7,8].map(id=>({...p,id,category:id===8?'Otros':'Bebidas',available:id===3?0:10,route_at:id===4?null:p.api_fetched_at,island_at:p.api_fetched_at}))}
 const news={seller:'a',date,focus:{week_start:'2026-12-14',items:[7,8,1].map(id=>({id,reason:'Rotación'}))}}
 assert.equal(salesWeek('2027-01-03'),'2026-12-28')
 const rows=suggestedMix(profile,catalog,news,now)
 assert.deepEqual(rows.map(x=>x.product.id),[2,1,7,5])
 assert.match(rows[0].reason,/30 días/)
 assert.equal(rows[0].gross,p.route_price)
 for(const update of [{seller:'b'},{date:'2026-12-14'},{focus:{...news.focus,week_start:'2026-12-07'}}]){
   assert.deepEqual(suggestedMix(profile,catalog,{...news,...update},now).map(x=>x.product.id),[2,1,5,6])
 }
 profile.coverage.recent_complete=false
 assert.doesNotMatch(suggestedMix(profile,catalog,news,now)[1].reason,/30 días/)
 assert.deepEqual(suggestedMix(profile,catalog,news,now+7200001),[])
 catalog.melinka=[1]
 assert.equal(suggestedMix(profile,catalog,news,now)[0].gross,p.island_price)
 catalog.items.forEach(p=>p.island_price=null)
 assert.deepEqual(suggestedMix(profile,catalog,news,now),[])
})

import {simulate,emptyCounts} from './discounts.ts'
const rules={boxes:[2,4,7,10],bottles:[3,6,9,12],flour:[2,6],bonus:[1,2,3],volume_enabled:true,volume_min:5,volume_rate:8,volume_label:"QA",seller_cap:2,pack_cap:3}
const quote=(counts,p=rules)=>simulate(p,{...emptyCounts,...counts})
test("El volumen especial suma al tramo general sin transferir la autorización",()=>{
 const result=quote({boxes:5,volume:5})
 assert.equal(result.total,10)
 assert.deepEqual(result.lines.map(l=>[l.rate,l.authorized,l.manager]),[[4,2,true],[8,8,false]])
 assert.equal(quote({volume:4}).special,false)
 assert.equal(quote({volume:6}).special,true)
 assert.equal(quote({volume:6},{...rules,volume_enabled:false}).special,false)
})
test("Las mismas cajas permiten un salto por grupo sin afectar harinas ni maletas topadas",()=>{
 const r=quote({boxes:4,bottles:6,flour:2,bonus:5})
 assert.equal(r.total,4)
 assert.deepEqual(r.lines.map(l=>l.rate),[3,3,1])
 assert.equal(quote({packs:12,bonus:2}).lines[0].rate,3)
 assert.equal(quote({boxes:1,bonus:5}).boxes.rate,0)
 assert.equal(quote({volume:5,bonus:2}).lines[0].rate,8)
})
test("Cada grupo comprueba su propio requisito y rechaza cantidades inválidas",()=>{
 const r=quote({boxes:2,bottles:6,bonus:1})
 assert.equal(r.boxes.raised,true)
 assert.equal(r.bottles.raised,false)
 assert.equal(r.bottles.missing,1)
 for(const n of [NaN,-1,0.5,100000])assert.throws(()=>quote({volume:n}))
})

import {netTrend,routeProgress} from './sales-field.ts'
test("Compara netos después de NC solo con base positiva y cierres completos",()=>{
 const stats={net_30d:"750",decline:"250"}
 const coverage={recent_complete:true,comparison_complete:true}
 assert.deepEqual(netTrend({stats,coverage}),{prior:1000,change:-250,percent:-25})
 assert.equal(netTrend({stats:{net_30d:1250,decline:-250},coverage}).percent,25)
 for(const update of [{decline:null},{net_30d:null},{decline:-750},{decline:-850},{net_30d:"?"}]){
   assert.equal(netTrend({stats:{...stats,...update},coverage}),null)
 }
 for(const key of Object.keys(coverage))assert.equal(netTrend({stats,coverage:{...coverage,[key]:false}}),null)
})
test("Distingue compradores de pedidos, atención pendiente, fuera de ruta y pedidos sin cliente",()=>{
 const day={seller:{code:"a"},planned:4,items:[{client_bsale_id:1,attention:{status:"done"}},
   {client_bsale_id:2},{client_bsale_id:3},{client_bsale_id:4,attention:{status:"not_done"}}]}
 const waiting=new Map([[2,{status:"done"}],[4,{status:"done"}]])
 const row={code:"a",synced:"ok",orders:6,customers:4,details:[2,2,3,4,5,null].map(client=>({client}))}
 const r=routeProgress(day,waiting,row)
 assert.deepEqual([r.attended,r.pending,r.missed,r.coverage,r.local],[2,1,1,50,1])
 assert.deepEqual(r.orders.types,{done:1,not_done:1,pending:1,outside:1})
 assert.equal(r.orders.unidentified,1)
 assert.equal(r.orders.effectiveness,50)
 assert.equal(r.status.get(3),"pending")
 for(const update of [{synced:null},{code:"b"},{orders:7},{customers:0}]){
   assert.equal(routeProgress(day,waiting,{...row,...update}).orders,null)
 }
 assert.equal(routeProgress(day,waiting).orders,null)
})
test("Puede haber OC aunque no coincidan con los atendidos",()=>{
 const day={seller:{code:"a"},planned:3,items:[{client_bsale_id:1,attention:{status:"done"}},{client_bsale_id:2},{client_bsale_id:3}]}
 const row={code:"a",synced:"ok",orders:2,customers:2,details:[{client:2},{client:10}]}
 const result=routeProgress(day,new Map(),row)
 assert.equal(result.orders.effectiveness,0)
 assert.deepEqual(result.orders.types,{done:0,not_done:0,pending:1,outside:1})
 const empty=routeProgress({...day,planned:0,items:[]},new Map(),row)
 assert.equal(empty.orders.effectiveness,null)
 assert.equal(empty.coverage,null)
})
