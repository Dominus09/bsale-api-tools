import test from 'node:test'
import assert from 'node:assert/strict'
import {available,price,santiagoDay,units,decide,localPortfolio,fold,clientSearch,stockStatus,productIndex,productMatches} from './sales-field.ts'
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
test('Stock de BC separa unidades sueltas, agotados, datos vencidos y cantidades del borrador',()=>{
 const now=Date.parse(p.api_fetched_at)
 const item={...p,available:48}
 assert.equal(stockStatus(available(item,now+7200000),12).label,'4 cajas en BC')
 assert.equal(stockStatus(available(item,now+7200001),12).tone,'unknown')
 assert.equal(stockStatus(null,12,4).tone,'unknown')
 assert.equal(stockStatus(0,12).tone,'empty')
 assert.equal(stockStatus(-2,12).remaining,0)
 assert.deepEqual(stockStatus(48,12,12),{tone:'available',label:'3 cajas para agregar',remaining:36})
 assert.equal(stockStatus(48,12,36).tone,'available')
 assert.deepEqual(stockStatus(48,12,43),{tone:'loose',label:'Solo 5 un. más',remaining:5})
 assert.equal(stockStatus(5,12).label,'Solo 5 un. en BC')
 for(const box of [null,0,1,2.5])assert.equal(stockStatus(1,box).tone,'available')
 assert.deepEqual(stockStatus(48,12,48),{tone:'full',label:'Todo en el pedido',remaining:0})
 assert.deepEqual(stockStatus(48,12,50),{tone:'empty',label:'Faltan 2 un.',remaining:0})
})
test('Pedidos y cotización priorizan el código exacto y después formatos con stock y precio de la lista elegida',()=>{
 const now=Date.parse(p.api_fetched_at)
 const base={...p,name:'Aceite QA',description:'Girasol',route_at:p.api_fetched_at,island_at:p.api_fetched_at}
 const index=productIndex([
   {...base,id:1,code:'QA1',bar_code:'001'},
   {...base,id:2,code:'QA10',bar_code:'0010',available:12,island_price:null},
   {...base,id:3,code:'QA11',bar_code:'0011',available:4,api_fetched_at:null},
   {...base,id:4,code:'QA12',bar_code:'0012',available:5}
 ])
 const ids=(q,island=false)=>productMatches(index,q,island,false,now).map(r=>r.item.id)
 assert.deepEqual(ids('girasol ACÉITE'),[2,4,1,3])
 assert.deepEqual(ids('aceite',true),[4,1,2,3])
 assert.deepEqual(ids('001'),[1,2,4,3])
 assert.deepEqual(ids('qa1'),[1,2,4,3])
 assert.deepEqual(ids(' '),[])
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

test('RUT en la cartera descargada conserva locales, códigos, tildes y filtros',()=>{
 const items=[
   {client_id:71,display_name:'Almacén A',city:'Quellón',rut:'12345670K',no_phone:false},
   {client_id:72,display_name:'Almacén B',city:'Castro',rut:'12.345.670-k',no_phone:true},
   {client_id:73,display_name:'C',rut:'765432103'},
   {client_id:74,display_name:'D',rut:null},
   {client_id:75,display_name:'Copia anterior'}
 ]
 const find=(q,mode='all')=>localPortfolio({items},mode,q,0,'oldest').items.map(c=>c.client_id)
 for(const q of ['12.345.670-K','12345670-k','12 345 670 k','12345670','12.34']){
   assert.deepEqual(find(q),[71,72])
 }
 assert.deepEqual(find('12345670k','no_phone'),[72])
 assert.deepEqual(find('76.543.210-3'),[73])
 for(const q of ['12.345.670-1','.-','otro12345670k'])assert.deepEqual(find(q),[])
 assert.deepEqual(find('quellon'),[71])
 assert.deepEqual(find('almacen b'),[72])
 assert.deepEqual(find('74'),[74])
 assert.deepEqual(find('anterior'),[75])
 assert.ok(clientSearch('76')({client_id:76})>clientSearch('76')(items[2]))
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
test("El tope se lee de la matriz y no altera las maletas ni el formato de volumen autorizado",()=>{
 const ladder=Array.from({length:10},(_,i)=>i+1)
 const policy={...rules,boxes:ladder,bottles:ladder,bonus:Array(9).fill(1),seller_cap:8,pack_cap:8,volume_min:84,volume_rate:12}
 const terms=(counts,p=policy)=>quote(counts,p).lines.map(l=>[l.kind,l.rate,l.authorized,l.manager])
 assert.deepEqual(terms({boxes:7}, {...policy,seller_cap:6}),[["boxes",7,6,true]])
 for(const n of [7,8,9,10]){
   assert.deepEqual(terms({boxes:n,bottles:n}),["boxes","bottles"].map(kind=>[kind,n,Math.min(n,8),n>8]))
 }
 assert.deepEqual(terms({boxes:8,bonus:1}),[["boxes",9,8,true]])
 assert.deepEqual(terms({boxes:1,packs:1,volume:84}),[["boxes",10,8,true],["packs",8,8,false],["volume",12,12,false]])
})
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

import {productLine,currentPrice,suggestedQuantity,isMelinka,bonusFormat} from './sales-field.ts'
import {quoteAmounts,quoteTerms} from './discounts.ts'

test("Cotiza cada presentación antes de redondear y solo toma precios vigentes de la lista elegida",()=>{
 const snapshot={...p,route_at:p.api_fetched_at,island_at:p.api_fetched_at}
 const now=Date.parse(p.api_fetched_at)
 assert.equal(isMelinka({melinka:[2]},2,""),true)
 assert.equal(isMelinka({melinka:[]},8," MELINKA "),true)
 assert.equal(currentPrice(snapshot,false,true,now),596)
 assert.equal(currentPrice(snapshot,true,true,now),null)
 assert.equal(currentPrice(snapshot,true,false,now+86400000),null)
 assert.equal(currentPrice(snapshot,false,false,now-1),null)
 const amounts=quoteAmounts(970,12,2)
 assert.deepEqual(amounts,{unit:{list:970,final:951,saving:19},box:{list:11640,final:11407,saving:233}})
 assert.equal(quoteAmounts(10,1,0).box,null)
 assert.equal(quoteAmounts(10,null,0).box,null)
 for(const rate of [-1,100,NaN])assert.throws(()=>quoteAmounts(1,12,rate))
})

test("Precios por línea, excepción solo del formato y simulación del paso siguiente",()=>{
 const counts={...emptyCounts,boxes:2}
 const terms=quoteTerms(rules,counts,"boxes")
 assert.equal(terms.rate,1)
 assert.deepEqual([terms.bonus.add,terms.bonus.rate,terms.next.add,terms.next.rate],[1,2,2,2])
 assert.equal(quoteTerms(rules,terms.bonus.counts,"boxes").withoutBonus,1)
 assert.equal(quoteTerms(rules,counts,"packs").rate,0)
 assert.equal(quoteTerms(rules,counts,"flour").bonus,null)
 const mix={...counts,volume:5}
 assert.equal(quoteTerms(rules,mix,"volume").rate,8)
 assert.equal(quoteTerms(rules,mix,"boxes").line.manager,true)
 assert.equal(quoteTerms(rules,mix,"boxes").rate,2)
 assert.equal(quoteTerms(rules,mix,"boxes").next,null)
 assert.equal(quoteTerms(rules,mix,"boxes").levels.some(row=>row.special),false)
 assert.equal(quoteTerms(rules,mix,"volume").levels.filter(row=>row.special).length,1)
 assert.equal(quoteTerms(rules,{...counts,volume:4},"volume").next.rate,8)
 assert.equal(quoteTerms(rules,{...counts,packs:8},"packs").levels.length,3)
})

test("Reconoce el formato publicado sin extender la promoción a otros envases ni productos excluidos",()=>{
 const policy={...rules,volume_label:"Marca QA 250 cc × 12",bonus_label:"Producto ZZ lata 450 cc × 6"}
 const item={category:"Cervezas",name:"MARCA QA",description:"DESECHABLE 250 CC (SEC 12)",units_per_box:12}
 const kind=updates=>productLine({...item,...updates},policy)
 assert.equal(kind({}),"volume")
 assert.equal(kind({units_per_box:10}),null)
 assert.equal(kind({description:"250 cc (SEC 10)"}),null)
 assert.equal(kind({description:"PACK X 12 LATA 250 CC (SEC 1)"}),"packs")
 assert.equal(kind({description:"LATA 400 CC (SEC 12)"}),"boxes")
 assert.equal(kind({description:"Remate 250 CC"}),null)
 assert.equal(kind({category:"Otros",name:"QA 2"}),null)
 assert.equal(kind({category:"Harinas",name:"QA 2"}),"flour")
 assert.equal(kind({category:"Vinos",name:"QA 3",description:"750 ml"}),"bottles")
 assert.equal(kind({category:"Vinos",name:"QA 3",description:"Tetra 1.5 L"}),"boxes")
 const extra={category:"Licores",name:"Producto ZZ",description:"Lata 450 cc",units_per_box:6}
 assert.equal(productLine(extra,policy),null)
 assert.equal(bonusFormat(extra,policy),true)
 assert.equal(bonusFormat({...extra,units_per_box:8},policy),false)
})

test("La reposición es un promedio limitado a existencias completas, con foco como alternativa sin historial",()=>{
 const now=Date.parse(p.api_fetched_at),date=santiagoDay(new Date(now))
 const item={...p,id:7,units_per_box:10,route_at:p.api_fetched_at,available:29}
 const history={variant_id:7,units:90,purchases:3}
 const profile={date,client:{client_id:5},habitual:[history],coverage:{recent_complete:true},not_recent:[]}
 assert.deepEqual(suggestedQuantity(item,"boxes",29,profile),{repeat:true,count:2,limited:true})
 assert.equal(suggestedQuantity(item,"boxes",9,profile),null)
 assert.equal(suggestedQuantity(item,"bottles",50,profile).count,30)
 assert.equal(suggestedQuantity(item,"flour",30,profile),null)
 profile.habitual=[]
 const catalog={date,seller:"a",melinka:[],items:[item]}
 const news={date,seller:"a",focus:{week_start:salesWeek(date),items:[{id:7,reason:"QA"}]}}
 assert.match(suggestedMix(profile,catalog,news,now)[0].reason,/Foco semanal/)
 assert.deepEqual(suggestedMix(profile,catalog,{...news,seller:"b"},now),[])
 assert.deepEqual(suggestedMix(profile,catalog,news,now+7200001),[])
})

import {priceOrder,opportunities,buyingRhythm} from './sales-field.ts'
const at=Date.parse(p.api_fetched_at),today=santiagoDay(new Date(at))
const article={...p,id:1,route_price:100,route_net:80,island_price:150,category:"Bebidas",
 name:"Refresco QA",description:"Lata 200 cc",route_at:p.api_fetched_at,island_at:p.api_fetched_at,available:500,units_per_box:6}
const catalog={items:[article],seller:"v",date:today,melinka:[99]}
const qaRules={...rules,volume_label:"Marca QA 250 cc × 12",bonus_label:"Extra QA lata 450 cc × 6"}
test("Pedido mixto con sueltas, elegibilidad y topes. Unidades y neto no se redondean antes de sumar",()=>{
 const calc=(count,excluded=false)=>priceOrder([{id:1,count,excluded}],catalog,false,at,qaRules,simulate)
 assert.equal(calc(11).saving,0)
 assert.equal(calc(13).gross,1288)
 assert.equal(calc(13).net,1030)
 assert.equal(calc(12,true).saving,0)
 assert.equal(calc(60).rows[0].manager,true)
 assert.equal(calc(60).rows[0].rate,2)
 assert.equal(calc(501).valid,false)
 assert.equal(priceOrder([{id:1,count:12}],catalog,true,at,qaRules,simulate).gross,1782)
 assert.equal(priceOrder([{id:1,count:12}],catalog,false,at+7200001,qaRules,simulate).valid,false)
 assert.equal(priceOrder([{id:1,count:12}],catalog,false,at+86400001,qaRules,simulate).gross,null)
 assert.equal(priceOrder([{id:3,count:1}],catalog,false,at,null,simulate).valid,false)
})
test("Un formato especial aporta a la escala pero su beneficio es exclusivo",()=>{
 const special={...article,id:2,category:"Cervezas",name:"Marca QA",description:"Desechable 250 cc (SEC 12)",units_per_box:12}
 const bonus={...article,id:3,name:"Extra QA",description:"Lata 450 cc (SEC 6)"}
 const calc=n=>priceOrder([{id:1,count:12},{id:2,count:12*n},{id:3,count:6}],{...catalog,items:[article,special,bonus]},false,at,qaRules,simulate)
 assert.equal(calc(4).result.special,false)
 assert.equal(calc(5).result.total,7)
 assert.deepEqual(calc(5).rows.map(r=>r.rate),[2,8,0])
 assert.equal(calc(5).counts.bonus,1)
})
test("Oportunidad de BC por afinidad, sin sumar al pedido ni filtrar datos de otro vendedor",()=>{
 const items=[{...article,rotation:"idle"},{...article,id:2,category:"Otra",rotation:"slow"},
   {...article,id:3,rotation:"slow",available:0},{...article,id:4,rotation:"idle",island_price:null}]
 const profile={date:today,habitual:[{variant_id:9,product_type:"Bebidas"}]}
 const news={date:today,seller:"v",focus:{week_start:salesWeek(today),items:[{id:2,reason:"De temporada"}]}}
 const suggest=(update,lines=[],skip=[],now=at)=>opportunities({...catalog,items},update,profile,true,lines,skip,now).map(r=>r.p.id)
 assert.deepEqual(suggest(news),[2,1])
 assert.deepEqual(suggest({...news,seller:"otro"}),[1])
 assert.deepEqual(suggest(news,[{id:2,count:1}],[1]),[])
 assert.deepEqual(suggest(news,[],[],at+7200001),[])
 assert.deepEqual(opportunities({...catalog,items},null,null,false,[],[],at),[])
})
test("Ritmo con tres días de compra distintos y sin contar notas de crédito",()=>{
 const profile={date:today,coverage:{recent_complete:true},recent_purchases:[1,6,6,1,9].map((document_type_id,i)=>({
   document_type_id,purchase_date:"2026-12-"+["01","05","05","09","14"][i]}))}
 assert.equal(buyingRhythm(profile),4)
 assert.equal(buyingRhythm({...profile,coverage:{recent_complete:false}}),null)
})

import {orderCatalog,bonusOpportunity} from './sales-field.ts'
test("Una caja de la campaña concuerda con SEC y formato aunque la marca esté invertida",()=>{
 const boost={...article,id:5,category:"Licor",name:"ZZ Producto",description:"Pomelo 8° 450 ML (SEC 6)",units_per_box:null}
 const policy={...qaRules,bonus_label:"Producto ZZ lata 450 cc × 6"}
 const source={...catalog,items:[article,boost]}
 const projected=orderCatalog(source,policy)
 assert.equal(projected.items[1].units_per_box,6)
 assert.equal(source.items[1].units_per_box,null)
 assert.equal(bonusFormat(projected.items[1],policy),true)
 for(const description of ["450 ML (SEC 8)","450 ML","Botella 450 ML (SEC 6)","750 ML (SEC 6)","Pack 450 ml (SEC 6)","Combo 450 ML (SEC 6)"]){
   const alt=orderCatalog({...catalog,items:[{...boost,description}]},policy).items[0]
   assert.equal(alt.units_per_box,null)
   assert.equal(bonusFormat(alt,policy),false)
 }
 const base=[{id:1,count:12}]
 const basket=priceOrder(base,projected,false,at,policy,simulate)
 assert.equal(basket.rows[0].rate,1)
 const hint=skip=>bonusOpportunity(projected,basket,policy,simulate,false,skip,at)
 assert.equal(hint([])?.count,6)
 assert.equal(hint([5]),null)
 const multi={...policy,bonus:[2,3,4]}
 const tier=priceOrder(base,projected,false,at,multi,simulate)
 assert.equal(bonusOpportunity(projected,tier,multi,simulate,false,[],at).count,12)
 const limited={...projected,items:[article,{...projected.items[1],available:11}]}
 assert.equal(bonusOpportunity(limited,tier,multi,simulate,false,[],at),null)
 const result=priceOrder([...base,{id:5,count:6}],projected,false,at,policy,simulate)
 assert.equal(result.counts.bonus,1)
 assert.equal(result.rows[0].rate,2)
 assert.equal(result.rows[1].rate,0)
})

import {caseOffers} from './sales-field.ts'
const lager={...article,id:11,name:"Lager QA",category:"Cervezas",description:"Lata 470 cc (SEC 24)",units_per_box:24,available:500}
const cider={...article,id:12,name:"Sidra QA",category:"Espumantes",route_price:250}
const campaign={...qaRules,boxes:[5,10,15,20],bonus:[2,2,3],seller_cap:3}
function quoteCases(lines,{items=[lager,cider],rules=campaign,skip=[],island=false,now=at,date=today,profile=null}={}){
 const source={...catalog,items,date}
 const news={date,seller:source.seller,focus:{week_start:salesWeek(date),items:[{id:cider.id,reason:"Prioridad"}]}}
 const order=priceOrder(lines,source,island,now,rules,simulate)
 const ideas=opportunities(source,news,profile,island,lines,skip,now)
 return caseOffers(source,order,rules,simulate,island,skip,now,ideas,profile)
}
test("Once cajas, cuatro más al 3% y alternativa con foco sin tocar el borrador",()=>{
 const lines=[{id:11,count:11*24}]
 const offer=quoteCases(lines)
 assert.deepEqual([offer.total,offer.target,offer.gap,offer.rate],[11,15,4,2])
 assert.deepEqual(lines,[{id:11,count:264}])
 const [single,mix]=offer.options
 assert.deepEqual(single.add.map(a=>[a.p.id,a.cases,a.unit,a.box]),[[11,4,97,2328]])
 assert.deepEqual([single.rate,single.savedOnBasket,single.saving,single.gross,single.delta],[3,264,1080,34920,9048])
 assert.deepEqual(mix.add.map(a=>[a.p.id,a.cases]),[[11,3],[12,1]])
 assert.deepEqual(mix.lines.map(l=>[l.id,l.count]),[[11,336],[12,6]])
 assert.deepEqual([mix.savedOnBasket,mix.gross,mix.delta],[264,34047,8175])
 for(const choice of offer.options){
   const projected=priceOrder(choice.lines,{...catalog,items:[lager,cider]},false,at,campaign,simulate)
   assert.equal(choice.gross,projected.gross)
   assert.equal(choice.saving,projected.saving)
 }
})
test("Hasta cinco cajas y solo si mejora el precio autorizado del pedido existente",()=>{
 for(let gap=1;gap<=5;gap++){
   const result=quoteCases([{id:11,count:(15-gap)*24}])
   assert.equal(result.gap,gap)
   assert.equal(result.options[0].add[0].cases,gap)
 }
 const lines=[{id:11,count:264}]
 for(const rules of [null,{...campaign,boxes:[5,10,17]},{...campaign,seller_cap:2}]){
   assert.equal(quoteCases(lines,{rules}),null)
 }
 assert.equal(quoteCases([{id:11,count:264,excluded:true}]),null)
 const boost={...article,id:9,name:"Extra QA",description:"Lata 450 cc (SEC 6)"}
 assert.equal(quoteCases([...lines,{id:9,count:12}],{items:[lager,boost]}),null)
 const pack={...lager,id:10,name:"Pack x 12"}
 assert.equal(quoteCases([{id:10,count:11}],{items:[pack,lager],rules:{...campaign,pack_cap:2}}),null)
 assert.equal(quoteCases(lines,{items:[{...lager,name:"Remate QA"}]}),null)
})
test("Las opciones respetan el saldo BC, la lista de Melinka, los omitidos y la fecha",()=>{
 const lines=[{id:11,count:264}]
 const offer=quoteCases(lines,{island:true})
 assert.equal(offer.options[0].gross,52380)
 assert.equal(quoteCases(lines,{skip:[12]}).options.length,1)
 assert.equal(quoteCases(lines,{skip:[11]}),null)
 assert.equal(quoteCases(lines,{now:at+7200001}),null)
 assert.equal(quoteCases(lines,{date:"2026-12-14"}),null)
 assert.equal(quoteCases(lines,{items:[{...lager,available:336},cider]}).options[0].add.length,2)
 for(const item of [{available:335},{island_price:null},{description:"Lata 470 cc (SEC 12)"},{units_per_box:null}]){
   assert.equal(quoteCases(lines,{items:[{...lager,...item},cider],island:true}),null)
 }
})
test("Respeta sueltas y promociones por formato sin extender el porcentaje a todo el pedido",()=>{
 const premium={...lager,id:13,name:"Marca QA",description:"Desechable 250 cc (SEC 12)",units_per_box:12}
 const lines=[{id:13,count:5*12},{id:11,count:6*24+3},{id:1,count:12,excluded:true}]
 const offer=quoteCases(lines,{items:[lager,article,premium]})
 assert.equal(offer.options[0].savedOnBasket,144)
 assert.equal(offer.options[0].lines[2].excluded,true)
 assert.equal(offer.options[0].lines[1].count,243)
 assert.deepEqual(offer.options[0].add.map(a=>a.p.id),[11])
 assert.equal(quoteCases([{id:13,count:11*12}],{items:[lager,premium]}),null)
})

test("La excepción de factura solo eleva líneas elegibles del 9% y 10% en este pedido",()=>{
 const ladder=Array.from({length:10},(_,i)=>i+1)
 const policy={...qaRules,boxes:ladder,bottles:ladder,bonus:Array(9).fill(1),seller_cap:8,pack_cap:8}
 for(const n of [8,9,10]){
   const lines=[{id:1,count:n*6+1}]
   const price=(approved,rules=policy)=>priceOrder(lines,catalog,false,at,rules,simulate,approved)
   assert.equal(price(false).gross,92*n*6+100)
   assert.equal(price(true).gross,(100-n)*n*6+100)
   assert.equal(price(false).rows[0].rate,8)
   assert.equal(price(true,{...policy,seller_cap:6}).rows[0].rate,6)
   assert.equal(price(false,{...policy,seller_cap:10}).rows[0].rate,8)
   lines[0].excluded=true
   assert.equal(price(true).saving,0)
 }
 assert.equal(quote({volume:5},{...policy,volume_rate:10}).lines[0].authorized,8)
 assert.equal(quote({volume:5},{...policy,volume_rate:12}).lines[0].authorized,12)
})

import {guidedSelection,typicalSpend} from './sales-guide.ts'
test("La ficha combina recuperación, reposición y venta cruzada sin señal, con precio y stock del local",()=>{
 const groceries=["Arroz","Aceite","Espirales","Salsa"].map((name,index)=>({
   ...article,name,category:"ABARROTES",id:index+10,units_per_box:10,available:index===3?0:50
 }))
 const market=[
   {city:"quellón",variant:12,anchor:10,buyers:17,together:12},
   {city:"quellón",variant:12,stores:24,buyers:18,repeat:14}
 ]
 const profile={
   date:today,client:{client_id:8,city:"Quellón"},coverage:{recent_complete:true},
   habitual:[],not_recent:[],recent_purchases:[],
   buying_signals:[
     {variant_id:10,last_purchase:"2026-10-31",interval_days:14,typical_units:20,purchases:4,last_paid:119},
     {variant_id:11,last_purchase:"2026-12-02",interval_days:14,typical_units:20,purchases:3}
   ]
 }
 const context={profile,now:at,query:"abarrots",limit:3,smaller:false,quantities:{},lines:[],skip:[],
   catalog:{...catalog,items:[article,...groceries],market},policy:qaRules,news:null}
 const options=guidedSelection(context)
 assert.deepEqual(options.map(o=>o.label),["Recuperar","Reponer","Complemento"])
 assert.deepEqual(options.map(o=>o.count),[20,20,10])
 assert.equal(options[0].price,100)
 assert.equal(options[0].previous.last_paid,119)
 assert.deepEqual(guidedSelection({...context,smaller:true}).map(o=>o.count),[10,10,10])
 assert.deepEqual(guidedSelection({...context,now:at+7200001}),[])
 const changed=guidedSelection({...context,skip:[10],lines:[{id:11,count:10}]})
 assert.deepEqual(changed.map(o=>o.label),["Se vende en la zona"])
 const elsewhere={...profile,client:{city:"Castro",client_id:99}}
 const island=guidedSelection({...context,profile:elsewhere,quantities:{10:999}})
 assert.equal(island[0].price,150)
 assert.equal(island[0].count,40)
 assert.ok(!island.some(o=>o.label==="Complemento"||o.label==="Se vende en la zona"))
 const partial=guidedSelection({...context,profile:{...profile,coverage:{recent_complete:false}}})
 assert.ok(!partial.some(o=>o.label==="Recuperar"||o.label==="Reponer"))
 const previous=[1000,2000,80000,60000].map((amount,i)=>({amount,document_type_id:i===3?9:6}))
 assert.equal(typicalSpend({...profile,recent_purchases:previous}),2000)
})

import {guidePool} from './sales-guide.ts'
function salesVisit(){
 const items=["Arroz","Aceite","Leche","Harina","Sidra","Gin","Cola","Fideos"].map((name,i)=>({
   ...article,id:i+1,name,category:["Abarrotes","Abarrotes","Lácteos","Harinas","Sidras","Licores","Bebidas","Abarrotes"][i],
   units_per_box:10,available:120
 }))
 const buying_signals=items.slice(0,4).map(({id})=>({variant_id:id,last_purchase:"2026-11-03",
   typical_units:20,interval_days:10,purchases:7-id}))
 const profile={date:today,client:{client_id:44,city:"Quellón"},coverage:{recent_complete:true},
   habitual:[],not_recent:[],recent_purchases:[],buying_signals}
 const news={seller:"v",date:today,focus:{week_start:"2026-12-14",items:items.slice(4)}}
 return {profile,now:at,query:"",limit:3,smaller:false,quantities:{},lines:[],skip:[],
   catalog:{...catalog,items,market:[]},policy:null,news}
}

test("Varias recompras antes que el foco, más categorías y nuevas opciones sin duplicar el pedido",()=>{
 const ctx=salesVisit()
 const first=guidedSelection(ctx)
 assert.equal(first.length,3)
 assert.ok(first.every(i=>i.label==="Recuperar"))
 assert.equal(guidePool(ctx).groups.length,6)
 assert.deepEqual(guidePool(ctx).counts,{known:4,lost:4,new:0})
 const accepted=first[0].product.id
 const next=guidedSelection({...ctx,lines:[{id:accepted,count:20}]})
 assert.equal(next.length,3)
 assert.ok(next.every(i=>i.product.id!==accepted&&!!i.previous))
 assert.deepEqual(guidedSelection({...ctx,mode:"new"}),[])
 assert.equal(guidedSelection({...ctx,category:"lacteos"})[0].product.name,"Leche")
 assert.equal(guidedSelection({...ctx,query:"abarrots",mode:"new"})[0].product.name,"Fideos")
 assert.equal(guidedSelection({...ctx,mode:"lost",skip:first.map(i=>i.product.id)}).length,1)
})

test("No sugiere sobrantes, cajas sin margen ni productos sin formato confirmado",()=>{
 const ctx=salesVisit()
 const items=ctx.catalog.items
 items[0].available=29
 items[1].available=30
 items[2].units_per_box=null
 items[3].available=50
 ctx.profile.buying_signals[3].typical_units=50
 items[4].available=9
 items[5].units_per_box=1
 items[5].available=2
 const pool=guidePool(ctx)
 assert.equal(pool.low,2) // Unconfirmed format is excluded separately.
 assert.deepEqual(guidedSelection(ctx).map(i=>i.product.name),["Aceite"])
 for(const query of ["sidra","gin","harina","leche","arroz"])
   assert.deepEqual(guidedSelection({...ctx,query,smaller:true}),[])
 assert.equal(guidedSelection({...ctx,quantities:{2:999}})[0].count,20)
})

test("El ritmo evita una reposición prematura y el vendedor puede consultar todo el historial",()=>{
 const ctx=salesVisit()
 ctx.profile.buying_signals[0].last_purchase="2026-12-13"
 assert.ok(!guidedSelection(ctx).some(i=>i.product.id===1))
 assert.equal(guidedSelection({...ctx,mode:"known",skip:[2,3,4]})[0].label,"Historial")
 ctx.profile.buying_signals[0].last_purchase="2026-12-05"
 assert.equal(guidedSelection({...ctx,mode:"known",skip:[2,3,4]})[0].label,"Reponer")
 ctx.profile.coverage.recent_complete=false
 assert.deepEqual(guidedSelection({...ctx,mode:"lost"}),[])
})

test("La compra conjunta del cliente pesa más que la popularidad general",()=>{
 const ctx=salesVisit()
 ctx.profile.buying_signals[0].linked=[{variant:3,together:4}]
 ctx.profile.buying_signals[2].interval_days=null
 ctx.profile.buying_signals[2].last_purchase="2026-12-07"
 ctx.catalog.market=[{city:"",variant:6,anchor:1,buyers:28,together:12}]
 const ideas=guidedSelection({...ctx,lines:[{id:1,count:10}]})
 assert.equal(ideas[0].product.name,"Leche")
 assert.equal(ideas[0].label,"Suele llevarlos juntos")
 assert.match(ideas[0].reason,/Arroz en 4 de 6/)
 assert.equal(ideas[2].label,"Complemento")
})

test("Ruta sin tendencia local, tienda sin historial y filtro de evidencia por comuna",()=>{
 const ctx=salesVisit()
 ctx.profile.buying_signals=[]
 ctx.catalog.market=[
   {city:"castro",variant:3,stores:15,buyers:12,repeat:9},
   {city:"",variant:4,stores:40,buyers:4,repeat:3},
   {city:"",variant:2,stores:40,buyers:11,repeat:1},
   {city:"",variant:7,stores:40,buyers:10,repeat:5},
   {city:"quellon",variant:1,stores:20,buyers:4,repeat:2}
 ]
 const ideas=guidedSelection(ctx)
 assert.deepEqual(ideas.map(i=>i.product.id),[1,7])
 assert.deepEqual(ideas.map(i=>i.label),["Se vende en la zona","Se vende en la ruta"])
 ctx.catalog.items[6].available=8
 assert.deepEqual(guidedSelection(ctx).map(i=>i.product.id),[1])
})

test("Elegir un formato del historial arma una propuesta nueva sin modificar el borrador",()=>{
 const ctx=salesVisit()
 ctx.profile.buying_signals[3].last_purchase="2026-12-14"
 assert.equal(guidePool(ctx).known.length,4)
 const picks=guidedSelection({...ctx,startWith:4})
 assert.equal(picks[0].product.id,4)
 assert.equal(picks[0].label,"Historial")
 assert.equal(picks.length,3)
 assert.deepEqual(ctx.lines,[])
 ctx.catalog.items[3].available=19
 assert.ok(guidedSelection({...ctx,startWith:4}).every(i=>i.product.id!==4))
})

import {contactPayload,pastedPhone,phoneStatus,validPhone} from "./contact-phone.ts"
test("El avance cuenta solo números válidos confirmados, incluso sin georreferencia",()=>{
  const data={phone:"912345678",verified:true,lat:null,lon:null,geo_verified:false}
  assert.equal(phoneStatus(data),"Verificados")
  assert.equal(phoneStatus({...data,verified:false,geo_verified:true}),"Por verificar")
  for(const phone of ["","91234","9123456789"])assert.equal(phoneStatus({...data,phone}),"Sin número")
})

test("La edición telefónica omite ubicación sin modificar la copia ni los reintentos antiguos",()=>{
  const phones={phone:"912345678",alternate:"652345678",verified:true,person:"QA",
    whatsapp:"alternate",schedule:"Martes",note:"Prueba"}
  const stamp={seller:"ruta-qa",version:"a".repeat(64)}
  const data={...phones,lat:-42.3,lon:-73.5,geo_verified:true}
  const entry={ticket:"ticket-qa",row:{...stamp,data}}
  assert.deepEqual(contactPayload({...entry,phoneOnly:true}),{...phones,...stamp})
  assert.deepEqual(contactPayload(entry),{...phones,...stamp,lat:-42.3,lon:-73.5,geo_verified:true})
  delete data.geo_verified
  assert.deepEqual(contactPayload(entry),{...phones,...stamp,lat:-42.3,lon:-73.5})
})

test("Contacto chileno sin recortar números, extensiones ni teléfonos adicionales",()=>{
 for(const n of ["912345678","221234567"])assert.ok(validPhone(n))
 for(const n of ["","+56912345678","123456789","9123456789","91234567","9abcdefgh","91234 5678"])
   assert.equal(validPhone(n),false)
 for(const n of ["+56 9 1234 5678","56912345678","912345678","9-1234-5678"])
   assert.equal(pastedPhone(n),"912345678")
 for(const n of ["+569123456789","912345678 x1","cel 912345678","912345678 987654321"])
   assert.equal(pastedPhone(n),null)
})

test("Acción por variante independiente, mejor tramo sin acumular y revisión de factura",()=>{
  const policy={...rules,volume_variant:300,volume_box:24,volume_rate:3,volume_min:2,
    bonus_label:"Extra QA",seller_cap:8,boxes:[1,2,3,4,5,6,7,8,9,10]}
  const product={id:300,name:"Lager QA",description:"330 cc",category:"Cervezas",units_per_box:24}
  assert.equal(productLine(product,policy),"volume")
  assert.equal(productLine({...product,id:301},policy),"boxes")
  assert.equal(productLine({...product,units_per_box:12},policy),null)
  assert.equal(productLine({...product,category:"Oferta"},policy),null)
  assert.equal(quote({volume:2},policy).lines[0].authorized,3)
  assert.equal(quote({volume:5},policy).lines[0].authorized,5)
  for(const volume_rate of [9,10]){
    const line=quote({volume:2},{...policy,volume_rate}).lines[0]
    assert.deepEqual([line.authorized,line.rate,line.manager],[8,volume_rate,true])
  }
})

const matrix079={...qaRules,seller_cap:8,boxes:[1,2,3,4,5,6,7,8,9,10],volume_enabled:false}
function ticket079(entries,approved=false){
 const items=entries.map((e,i)=>({...article,available:5000,id:i+1,...e}))
 return priceOrder(items.map(({id,count})=>({id,count})),{...catalog,items},false,at,matrix079,simulate,approved)
}
test("079 · clasificación explícita y exclusiones antes de tramos y comodín",()=>{
 const order=ticket079([{mode:"boxes",count:6},{mode:"sacks",restriction:"total",count:50},
   {mode:"sacks",restriction:"volume",count:2},{mode:"pending",count:36},
   {mode:"boxes",joker:true,restriction:"total",count:12},{mode:"boxes",conflict:true,count:12},
   {mode:"bottles",count:3},{mode:"flour",count:2},{mode:"packs",count:1}])
 assert.equal(order.counts.boxes,3)
 assert.equal(order.counts.bonus,0)
 assert.deepEqual(order.rows.map(r=>r.rate),[4,0,0,0,0,0,1,1,3])
})
test("079 · acción por SKU preautorizada, sueltas a lista, resto sujeto al 8%",()=>{
 const calc=(count,approved=false,changes={})=>ticket079([
  {count,mode:"boxes",units_per_box:24,special:{minimum:64,rate:12,box:24},...changes},
  {mode:"boxes",count:6}],approved)
 assert.equal(calc(64*24-1).rows[0].rate,8)
 const order=calc(64*24+1)
 assert.equal(order.counts.boxes,65)
 assert.equal(order.rows[0].eligible,1536)
 assert.deepEqual(order.rows.map(r=>[r.rate,r.manager]),[[12,false],[8,true]])
 assert.deepEqual(calc(1536,true).rows.map(r=>r.rate),[12,10])
 assert.equal(calc(1536,false,{units_per_box:12}).rows[0].rate,8)
 assert.deepEqual(calc(1536,false,{restriction:"volume"}).rows.map(r=>r.rate),[0,8])
 assert.deepEqual(calc(1536,false,{restriction:"total"}).rows.map(r=>r.rate),[0,1])
})

import {bands,matches,select,priority,filters} from './sales-recovery.ts'
test('Recuperar separa tramos, clientes sin historial, datos incompletos y OC',()=>{
 for(const [days,index] of [[4,1],[6,1],[7,2],[14,2],[15,3],[29,3],[30,4],[44,4],[45,6],[59,6],[60,7],[89,7],[90,8],[191,8]]){
   assert.equal(matches({days},bands[index]),true)
   assert.equal(matches({days},bands[5]),days>=45)
   assert.equal(matches({days},bands[0]),true)
 }
 for(const [row,index] of [[{days:null},9],[{days:55,ordered:true},10],[{days:45,uncertain:true},11]]){
   assert.deepEqual(bands.filter(b=>matches(row,b)),[bands[index]])
 }
 assert.equal(matches({days:3},bands[0]),false)
})
test('Recuperar distingue intento, respuesta y fecha de seguimiento',()=>{
 const r={name:'Local QA',city:'Castro',rut:'12345678-5',days:8,cadence:14}
 const attempt={...r,contact:{status:'not_done',reason:'No responde',follow_up:'2026-12-04'}}
 const day='2026-12-05'
 assert.deepEqual(select([r,attempt],'12.345.678','Castro',filters[2],day),[attempt])
 assert.deepEqual(select([r,attempt],'','',filters[4],day),[attempt])
 assert.ok(priority(attempt,day)>priority(r,day))
 assert.ok(priority({...r,cadence:7},day)>priority(r,day))
})

import {due,overlay} from './sales-recovery.ts'
test('Recuperar respeta Ruta, OC, reintentos y resultados locales',()=>{
 const day='2026-12-01', now=Date.parse(day+'T16:00Z')
 const row={id:1,contact:null}
 assert.equal(due(row,day,now,true),false)
 assert.equal(due({...row,ordered:true},day,now,false),false)
 const body={expected_date:day,occurred_at:day+'T15:00Z',follow_up_at:day+'T17:00Z'}
 const local=overlay(row,[{client:1,body}])
 assert.equal(due(local,day,now,false),false)
 assert.equal(due(local,day,now+3600000,false),true)
 assert.equal(due(local,day,now+3600000,true),false)
 assert.equal(overlay(row,[{client:2,body}]),row)
 const newer={id:1,contact:{recorded_at:day+'T16:00Z',day}}
 assert.equal(overlay(newer,[{client:1,body}]),newer)
 assert.equal(due(newer,day,now,false),false)
})

import {validOpportunities} from './opportunity-copy.ts'
test('Oportunidades solo sirven para el rutero y el día de la sesión, con cierre de ayer',()=>{
 const seller='vendedor_1',date='2026-01-01'
 const item={seller,id:74,products:[]}
 const data={seller,date,through:'2025-12-31',complete:true,orders_complete:false,products_complete:false,items:[item]}
 assert.equal(validOpportunities(data,seller,date),true)
 assert.equal(validOpportunities(data,'vendedor_2',date),false)
 assert.equal(validOpportunities(data,seller,'2026-01-02'),false)
 for(const change of [{through:date},{items:null},{items:[{...item,seller:'vendedor_3'}]},{items:[{seller,id:74}]},{orders_complete:undefined}]){
   assert.equal(validOpportunities({...data,...change},seller,date),false)
 }
 assert.equal(validOpportunities(undefined,seller,date),false)
})

import {clientOpportunity,volumeChange} from "./sales-guide.ts"

function guideOpportunity(){
 const ctx=salesVisit()
 const product={variant_id:4,name:"Harina",units_per_box:10,before_units:65,recent_units:0,
   status:"lost",last_purchase:"2026-11-03"}
 const item={id:44,seller:"v",risk:true,ordered_today:false,products:[product]}
 return {ctx,item,product,data:{date:today,seller:"v",complete:true,products_complete:true,items:[item]}}
}

test("La ficha usa solo alertas descargadas del vendedor, cliente y fecha vigentes",()=>{
 const {data,item}=guideOpportunity()
 assert.equal(clientOpportunity(data,44,"v",today),item)
 for(const change of [{complete:false},{date:"2001-01-01"},{seller:"otra"},{items:[{...item,seller:"otra"}]}]){
   assert.equal(clientOpportunity({...data,...change},44,"v",today),undefined)
 }
 assert.equal(clientOpportunity(data,42,"v",today),undefined)
 assert.equal(clientOpportunity(data,44,"otra",today),undefined)
 assert.equal(clientOpportunity(null,44,"v",today),undefined)
 const partial=clientOpportunity({...data,products_complete:false},44,"v",today)
 assert.equal(partial.risk,true)
 assert.deepEqual(partial.products,[])
})

test("Una sola propuesta inicial prioriza pérdidas de formato, sin sugerir las unidades de todo el mes",()=>{
 const {ctx,item,product}=guideOpportunity()
 const options={...ctx,opportunity:item,limit:1}
 const picked=guidedSelection(options)
 assert.deepEqual(picked.map(i=>[i.product.id,i.count,i.label]),[[4,20,"Recuperar"]])
 assert.equal(volumeChange(product),"6 cajas + 5 un. → 0 un.")
 assert.equal(picked[0].reason,"6 cajas + 5 un. → 0 un. · Períodos de 28 días")
 assert.notEqual(guidedSelection({...options,skip:[4]})[0].product.id,4)
 assert.notEqual(guidedSelection({...options,lines:[{id:4,count:20}]})[0].product.id,4)
 for(const change of [{ordered_today:true},{seller:"otro"},{id:77}]){
   assert.deepEqual(guidedSelection({...options,opportunity:{...item,...change}}),guidedSelection({...ctx,limit:1}))
 }
 assert.equal(guidedSelection({...options,now:at+7200001}).length,0)
 const sku=ctx.catalog.items[3]
 for(const change of [{available:20},{route_at:null},{units_per_box:null}]){
   const items=ctx.catalog.items.map(p=>p===sku?{...p,...change}:p)
   assert.notEqual(guidedSelection({...options,catalog:{...ctx.catalog,items}})[0].product.id,4)
 }
})

test("Una baja de volumen no adelanta la recompra ni aparece como novedad al faltar historial detallado",()=>{
 const {ctx,item,product}=guideOpportunity()
 const options={...ctx,opportunity:item,limit:1}
 Object.assign(product,{status:"down",recent_units:20,last_purchase:"2026-12-05"})
 ctx.profile.buying_signals[3].last_purchase=product.last_purchase
 assert.equal(guidedSelection(options)[0].label,"Bajó la compra")
 ctx.profile.buying_signals[3].last_purchase=product.last_purchase="2026-12-14"
 assert.notEqual(guidedSelection(options)[0].product.id,4)
 ctx.profile.buying_signals=[]
 product.last_purchase="2026-12-05"
 assert.equal(guidedSelection(options)[0].count,10)
 assert.equal(guidedSelection({...options,query:"harina",mode:"new"}).length,0)
})
