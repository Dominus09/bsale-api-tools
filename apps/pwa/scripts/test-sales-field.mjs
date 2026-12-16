import {chromium} from "@playwright/test"
import assert from "node:assert/strict"
import {spawn} from "node:child_process"
import {setTimeout as pause} from "node:timers/promises"

// Run the actual production bundle with synthetic responses and no ERP access.
const origin="http://127.0.0.1:3287"
const server=spawn(process.execPath,[".next/standalone/server.js"],{
  stdio:"inherit",env:{...process.env,HOSTNAME:"127.0.0.1",PORT:"3287",API_PROXY_TARGET:"http://127.0.0.1:1"}
})
let browser
let page
try {
  for(let i=0;i<60;i++){
    if(await fetch(origin+"/sw.js").then(r=>r.ok).catch(()=>false))break
    await pause(250)
  }
  browser=await chromium.launch({channel:"chrome",headless:true})
  const context=await browser.newContext({viewport:{width:375,height:812},timezoneId:"America/Santiago"})
  await context.addInitScript(()=>{
    Object.defineProperty(navigator,"clipboard",{value:{writeText:async code=>{window.copied=code}}})
    if(location.hostname!=="127.0.0.1")return
    localStorage.setItem("pwa_token","qa")
    localStorage.setItem("pwa_user_id","123")
    const real=window.fetch.bind(window)
    const date=new Intl.DateTimeFormat("sv-SE",{timeZone:"America/Santiago"}).format(new Date())
    const monday=new Date(date+"T12:00:00Z")
    monday.setUTCDate(monday.getUTCDate()-((monday.getUTCDay()+6)%7))
    const seller={code:"vendedor_1",name:"Ruta QA"}
    const client={client_bsale_id:42,position:1,display_name:"Cliente QA",city:"Melinka",attention_type:"telefonico"}
    const today=()=>({date,seller,planned:1,attention_enabled:true,journey:{id:10,started_at:new Date().toISOString()},
      items:[{...client,attention:JSON.parse(localStorage.getItem("confirmed")||"null")}]})
    window.fetch=async (input,init)=>{
      const url=new URL(input.url||input,location.href)
      const path=url.pathname
      if(path==="/product-photo"&&navigator.onLine){
        const code=url.searchParams.get("code")
        const key="photo-"+code
        localStorage.setItem(key,String(Number(localStorage.getItem(key))+1))
        if(code?.startsWith("fail"))return new Response(null,{status:502})
        if(code==="missing")return new Response(null,{status:404})
        const canvas=document.createElement("canvas")
        canvas.width=canvas.height=4
        const blob=await new Promise(resolve=>canvas.toBlob(resolve,"image/webp"))
        return new Response(blob,{headers:{"Content-Type":"image/webp","Date":new Date().toUTCString()}})
      }
      if(!path.startsWith("/api-upstream/"))return real(input,init)
      if(!navigator.onLine)throw TypeError("Disconnected")
      if(path.endsWith("/auth/me"))return Response.json({id:123,email:"qa@example.invalid",has_pwa_access:true,profiles:["vendedor"]})
      if(path.endsWith("/orders"))return Response.json({date,items:[{code:seller.code,orders:3,customers:2,net:3500,synced:new Date().toISOString(),
        details:[{number:20,client:42,net:2000},{number:21,client:42,net:1000},{number:22,client:55,net:500}]}]})
      if(path.endsWith("/today"))return Response.json(today())
      const coverage={closed:92,expected:180,recent_complete:false,comparison_complete:false}
      if(path.endsWith("/route-summary"))return Response.json({date,coverage,items:{}})
      if(path.endsWith("/clients"))return Response.json({date,coverage,items:[{client_id:42,display_name:client.display_name,city:client.city,no_geo:true,no_phone:false},{client_id:43,display_name:"QA Ruta",city:"Quellón",no_geo:false,no_phone:true}],has_more:false})
      if(path.endsWith("/clients/42")||path.endsWith("/clients/43"))return Response.json({date,coverage,history_from:date,stats:{net_30d:0,credits_30d:0,purchases_30d:0,credit_net_30d:0},
        client:path.endsWith("/43")?{client_id:43,display_name:"QA Ruta",city:"Quellón"}:{client_id:42,display_name:client.display_name,city:client.city},not_recent:[],recent_purchases:[],
        habitual:[{variant_id:1,purchases:3,product_type:"Bebidas",units:6,last_purchase:date}]})
      if(path.endsWith("/field-catalog"))return Response.json({date,seller:seller.code,price_source:"raw-v2",melinka:[42],items:[
        {id:1,bar_code:"0012345678901",name:"Bebida QA",description:"500 ml",category:"Bebidas",available:25,units_per_box:12,
         route_at:new Date().toISOString(),island_at:new Date().toISOString(),api_fetched_at:new Date().toISOString(),route_price:735,island_price:970,route_net:500,island_net:807},
        ...Array.from({length:12},(_,i)=>({id:100+i,name:"Error QA "+i,photo:"https://cat.quillotana.cl/products/fail"+i+".webp",available:1})),
        {id:90,name:"Sin foto QA",photo:"https://cat.quillotana.cl/products/missing.webp",available:1},
        {id:2,name:"Foto oculta QA",photo:"https://cat.quillotana.cl/products/987654.webp",available:1},
        {id:3,name:"Agotado QA",photo:"https://cat.quillotana.cl/products/zero.webp",available:0},
        {id:4,name:"Stock desconocido QA",photo:"https://cat.quillotana.cl/products/unknown.webp",available:null} ]})
      if(path.endsWith("/publications"))return Response.json({date,seller:seller.code,strategies:[
        {id:1,title:"Estrategia QA",revision:1,
         policy:{boxes:[2,4,7],bottles:[4,6,9],flour:[2],bonus:[1,3],seller_cap:2,pack_cap:2,bonus_cap:2,bonus_label:"Extra QA",volume_label:"Formato QA",volume_enabled:true,volume_min:5,volume_rate:8,recovery_enabled:false},description:"Condición comercial QA",starts_on:date,ends_on:date,highlighted:true,flyer:"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aD70AAAAASUVORK5CYII="}],
        focus:{week_start:monday.toISOString().slice(0,10),items:[{id:1,reason:"Prioridad QA"}]}})
      if(path.endsWith("/attention")){
        localStorage.setItem("writes",String(Number(localStorage.getItem("writes"))+1))
        localStorage.setItem("confirmed",JSON.stringify({status:JSON.parse(init.body).status,recorded_at:new Date().toISOString()}))
        return Response.json(today())
      }
      return Response.json({date,items:[]})
    }
  })
  const open=async path=>{
    page=await context.newPage()
    page.setDefaultTimeout(15000)
    page.on("pageerror",error=>console.error(error.message))
    await page.goto(origin+path)
  }
  await open("/vendedores")
  await page.getByText(/Fichas de ruta 1\/1/).waitFor()
  await page.waitForFunction(async()=>!!await caches.match("/vendedores")&&!!await caches.match("/despachos"))
  const fit=async widths=>{
    for(const width of widths){
      await page.setViewportSize({width,height:812})
      assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth&&
        [...document.querySelectorAll(".seller, .sales-profile, .quote-dialog[open], .customer-quote[open], .quote-prices, .quote-compare, .quote-card, .quote-groups button, .profile-tabs button, .sales-grid button")]
          .every(el=>!el.clientWidth||el.scrollWidth<=el.clientWidth+1)), "Overflow at "+width)
    }
  }
  await page.getByText("Revisar 1 pendiente con OC",{exact:false}).waitFor()
  await page.getByText("Ver pedidos",{exact:true}).click()
  assert.equal(await page.locator(".oc-row").count(),3)
  assert.equal(await page.getByText("Atención pendiente",{exact:true}).count(),2)
  await page.getByText("Fuera de ruta",{exact:true}).waitFor()
  await fit([320,768,375])
  await page.getByRole("button",{name:/Revisar 1 pendiente con OC/}).click()
  await page.getByText(/Falta registrar atención/).waitFor()
  assert.equal(await page.evaluate(()=>localStorage.getItem("writes")),null)
  const ficha=page.getByRole("button",{name:"Ficha",exact:true})
  await ficha.scrollIntoViewIfNeeded()
  const y=await page.evaluate(()=>scrollY)
  await ficha.click()
  await page.getByText(/Ya tiene una OC hoy/).waitFor()
  await page.getByText(/Última compra del formato/).waitFor()
  await page.getByRole("button",{name:/Volver/}).click()
  await ficha.waitFor()
  assert.ok(Math.abs(await page.evaluate(()=>scrollY)-y)<2)
  assert.equal(await page.evaluate(()=>localStorage.getItem("writes")),null)
  await page.getByRole("button",{name:"Menú",exact:true}).click()
  await page.locator('.sales-drawer a[href="#negotiate"]').click()
  const quantity=name=>page.getByRole("textbox",{name,exact:true})
  await quantity("Cajas generales").fill("1")
  await page.getByText("Falta 1 caja para el tramo del 1%",{exact:true}).waitFor()
  await page.getByRole("button",{name:"Sumar Cajas generales"}).click()
  await page.getByRole("button",{name:/Simular con comodín/}).click()
  assert.equal(await quantity("Extra QA · cajas").inputValue(),"1")
  await page.getByText(/Comodín aplicado/).waitFor()
  await page.getByRole("button",{name:/Licores y vinos/}).click()
  await quantity("Unidades").fill("4")
  assert.equal(await page.locator(".quote-line strong").allTextContents().then(r=>r.join(",")),"2%,2%")
  await page.getByRole("button",{name:/Harinas/}).click()
  await quantity("Cajas equivalentes").fill("2")
  assert.equal(await page.locator(".quote-line strong").last().textContent(),"1%")
  await fit([320,768,375])
  const finder=page.getByRole("searchbox",{name:"Buscar para cotizar"})
  await finder.fill("0012345678901")
  await finder.press("Enter")
  const priceBoard=()=>page.locator(".quote-card > .price-board")
  await priceBoard().getByText("$720",{exact:true}).waitFor()
  await page.getByRole("button",{name:"Neto",exact:true}).click()
  await priceBoard().getByText("$490",{exact:true}).waitFor()
  await page.getByLabel("Cliente para negociar").selectOption("42")
  await priceBoard().getByText("$970",{exact:true}).waitFor()
  assert.equal(await quantity("Cajas generales").inputValue(),"")
  await page.getByText(/Ya tiene un pedido hoy/).waitFor()
  assert.equal(await page.locator(".quote-card .try-count").count(),0)
  await page.getByLabel("Cliente para negociar").selectOption("43")
  await priceBoard().getByText("$735",{exact:true}).waitFor()
  await page.getByRole("button",{name:/Probar reposición/}).click()
  assert.equal(await quantity("Cajas generales").inputValue(),"1")
  await page.getByRole("button",{name:/Simular .* por unidad/}).click()
  assert.equal(await quantity("Cajas generales").inputValue(),"2")
  await page.getByRole("button",{name:"Deshacer simulación"}).click()
  assert.equal(await quantity("Cajas generales").inputValue(),"1")
  await page.locator(".quote-compare summary").click()
  await fit([320,768,375])
  console.log("PASS barcode, live pricing, list isolation, client history and next tier")
  console.log("PASS order detail, pending buyers, no automatic visits, mixed group preview")
  await page.getByRole("button",{name:"Menú",exact:true}).click()
  await page.locator('.sales-drawer a[href="#catalog"]').click()
  await page.getByText("Descargar fotos sin conexión",{exact:true}).click()
  await page.getByText(/1 de 14 fotos guardadas · 13 pendientes · 12 con error · 1 no disponibles · Reintenta/).waitFor()
  assert.equal(await page.evaluate(()=>localStorage.getItem("photo-987654")),"1")
  assert.equal(await page.evaluate(()=>localStorage.getItem("photo-zero")),null)
  assert.equal(await page.evaluate(()=>localStorage.getItem("photo-unknown")),null)
  await page.getByText("Descargar fotos sin conexión",{exact:true}).click()
  await page.getByText(/1 de 14 fotos guardadas · 13 pendientes · 12 con error · 1 no disponibles · Reintenta/).waitFor()
  assert.equal(await page.evaluate(()=>localStorage.getItem("photo-987654")),"1")
  await page.waitForFunction(()=>localStorage.getItem("photo-fail11")==="2")
  await page.getByText("Descargar fotos sin conexión",{exact:true}).waitFor()
  assert.equal(await page.evaluate(()=>localStorage.getItem("photo-987654")),"1")
  console.log("PASS stocked photo scope, 12 failures, missing photo, resume without duplicate download")
  await page.locator(".products .shot").first().click()
  assert.equal(await page.evaluate(()=>window.copied),"0012345678901")
  await page.getByText(/735/).first().waitFor()
  await page.getByLabel("Cliente para cotizar").selectOption("42")
  await page.getByText(/970/).first().waitFor()
  assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth))
  await page.getByRole("button",{name:"Menú",exact:true}).click()
  await page.locator('.sales-drawer a[href="#offers"]').click()
  await page.getByText("Estrategia QA",{exact:true}).waitFor()
  await page.close()
  await context.setOffline(true)
  await open("/despachos")
  await page.getByText("Ruta QA",{exact:true}).waitFor()
  await page.locator(".sales-grid button").filter({hasText:"Catálogo"}).click()
  await page.getByText(/735/).first().waitFor()
  await page.getByLabel("Cliente para cotizar").selectOption("42")
  await page.getByText("Con stock y precio",{exact:true}).click()
  const photo=page.locator('.products img[src*="987654"]')
  await photo.scrollIntoViewIfNeeded()
  await photo.evaluate(img=>img.decode())
  assert.equal(await photo.evaluate(img=>img.naturalWidth),4)
  await page.locator(".products article").first().getByRole("button",{name:"Cotizar"}).click()
  await priceBoard().getByText("$970",{exact:true}).waitFor()
  await page.getByRole("button",{name:"Cerrar",exact:true}).click()
  await page.getByText("Todos",{exact:true}).first().click()
  assert.equal(await page.getByRole("button",{name:"+ Agregar",exact:true}).count(),0)
  await page.getByRole("button",{name:"Menú",exact:true}).click()
  await page.locator('.sales-drawer a[href="#offers"]').click()
  await page.getByText("Estrategia QA",{exact:true}).waitFor()
  await page.getByRole("button",{name:"Menú",exact:true}).click()
  await page.locator('.sales-drawer a[href="#focus"]').click()
  await page.getByText("Prioridad QA",{exact:true}).waitFor()
  await page.getByRole("button",{name:"Menú",exact:true}).click()
  await page.locator('.sales-drawer a[href="#clients"]').click()
  await page.getByRole("button",{name:"Sin georreferencia",exact:true}).click()
  await page.getByText("Cliente QA",{exact:true}).waitFor()
  await page.getByText("QA Ruta",{exact:true}).waitFor({state:"detached"})
  await page.getByText("Cliente QA",{exact:true}).waitFor()
  await page.getByRole("button",{name:"Sin teléfono",exact:true}).click()
  await page.getByText("Cliente QA",{exact:true}).waitFor({state:"detached"})
  await page.getByText("QA Ruta",{exact:true}).waitFor()
  await page.getByRole("button",{name:"Menú",exact:true}).click()
  await page.locator('.sales-drawer a[href="#orders"]').click()
  await page.getByText("Coming soon",{exact:true}).waitFor()
  console.log("PASS offline publications, missing-data filters and orders placeholder")
  await page.getByRole("button",{name:"Menú",exact:true}).click()
  await page.locator('.sales-drawer a[href="#agenda"]').click()
  await page.getByRole("button",{name:"Ficha",exact:true}).click()
  await page.getByText("Qué ofrecer hoy",{exact:true}).waitFor()
  await page.getByText("Parcial",{exact:true}).waitFor()
  assert.equal(await page.getByRole("textbox").count(),0)
  await fit([320,768,375])
  await page.getByRole("button",{name:"Productos",exact:true}).click()
  await page.getByText("Productos habituales",{exact:true}).waitFor()
  await page.getByRole("button",{name:"Resumen",exact:true}).click()
  await page.getByRole("button",{name:"Negociar",exact:true}).click()
  await quantity("Cajas generales").fill("2")
  await page.getByRole("button",{name:"+ Formato QA",exact:true}).click()
  await quantity("Formato QA · cajas").fill("5")
  await page.getByText(/Requiere Gerencia y factura/).waitFor()
  await page.getByText(/Volumen autorizado para el vendedor/).waitFor()
  await page.getByText("8%",{exact:true}).waitFor()
  await priceBoard().getByText("$951",{exact:true}).waitFor()
  await priceBoard().getByRole("button",{name:"Mostrar al cliente"}).click()
  await page.getByRole("button",{name:"Confirmar y mostrar"}).click()
  const screen=page.getByRole("dialog",{name:"Precio para el cliente"})
  await screen.getByText("$11.407",{exact:true}).waitFor()
  assert.match(await screen.innerText(),/Ahorras .*233 por caja/)
  assert.doesNotMatch(await screen.innerText(),/Gerencia|comodín|tramo|%|Estrategia|Cliente QA|QA Ruta|Melinka|Extra QA|Formato QA|BC/i)
  await fit([320,375,768,1024,375])
  await screen.getByRole("button",{name:"Volver",exact:true}).click()
  assert.equal(await quantity("Formato QA · cajas").inputValue(),"5")
  console.log("PASS offline customer view, case rounding, seller cap and no internal data")
  await fit([320,768,375])
  await page.getByRole("button",{name:"Limpiar cantidades"}).click()
  assert.equal(await quantity("Cajas generales").inputValue(),"")
  await page.getByRole("button",{name:"Cerrar",exact:true}).click()
  console.log("PASS offline simulation with independent approval per line")
  await page.locator(".offer-grid").getByRole("button",{name:"Cotizar",exact:true}).click()
  await priceBoard().getByText("$970",{exact:true}).waitFor()
  await page.getByRole("button",{name:"Cerrar",exact:true}).click()
  const mix=page.getByRole("button").filter({hasText:"Reposición"})
  await mix.getByText(/970/).waitFor()
  await mix.click()
  assert.equal(await page.evaluate(()=>window.copied),"0012345678901")
  await page.locator("summary").filter({hasText:"Estrategia QA"}).click()
  await page.locator(".sales-profile > section > details[open]").getByText("Condición comercial QA",{exact:true}).waitFor()
  await page.getByRole("button",{name:/Volver/}).click()
  console.log("PASS offline route profile, active strategy, Melinka price and barcode")
  await page.getByRole("button",{name:"Contactado",exact:true}).click()
  await page.getByText(/Guardado aquí/).waitFor()
  await page.close()
  await open("/vendedores#agenda")
  await page.getByText(/Guardado aquí/).waitFor()
  await context.setOffline(false)
  await page.getByText(/Registrado a las/).waitFor()
  await page.reload()
  await page.getByText(/Registrado a las/).waitFor()
  assert.equal(await page.evaluate(()=>localStorage.getItem("writes")),"1")
  console.log("PASS menu, prices, offline restart, persistence and reconnect")
} catch(e) {
  if(page&&!page.isClosed())console.error(page.url(),(await page.locator("body").innerText()).slice(0,1800))
  throw e
} finally {
  await browser?.close()
  server.kill()
}
