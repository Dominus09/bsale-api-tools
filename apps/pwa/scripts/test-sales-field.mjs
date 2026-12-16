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
      if(path.endsWith("/today"))return Response.json(today())
      const coverage={closed:92,expected:180,recent_complete:false,comparison_complete:false}
      if(path.endsWith("/route-summary"))return Response.json({date,coverage,items:{}})
      if(path.endsWith("/clients"))return Response.json({date,coverage,items:[{client_id:42,display_name:client.display_name,city:client.city},{client_id:43,display_name:"QA Ruta",city:"Quellón"}],has_more:false})
      if(path.endsWith("/clients/42"))return Response.json({date})
      if(path.endsWith("/field-catalog"))return Response.json({date,seller:seller.code,price_source:"raw-v2",melinka:[42],items:[
        {id:1,bar_code:"0012345678901",name:"Bebida QA",description:"500 ml",category:"Bebidas",available:25,units_per_box:12,
         route_at:new Date().toISOString(),island_at:new Date().toISOString(),api_fetched_at:new Date().toISOString(),route_price:735,island_price:970},
        ...Array.from({length:12},(_,i)=>({id:100+i,name:"Error QA "+i,photo:"https://cat.quillotana.cl/products/fail"+i+".webp",available:1})),
        {id:90,name:"Sin foto QA",photo:"https://cat.quillotana.cl/products/missing.webp",available:1},
        {id:2,name:"Foto oculta QA",photo:"https://cat.quillotana.cl/products/987654.webp",available:1},
        {id:3,name:"Agotado QA",photo:"https://cat.quillotana.cl/products/zero.webp",available:0},
        {id:4,name:"Stock desconocido QA",photo:"https://cat.quillotana.cl/products/unknown.webp",available:null} ]})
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
  await page.getByText("Todos",{exact:true}).first().click()
  await page.getByRole("button",{name:"+ Agregar",exact:true}).click()
  const drawer=()=>page.getByRole("dialog",{name:"Borrador del pedido"})
  await drawer().getByText("+ Caja × 12").click()
  await drawer().getByText("Guardar en borrador").click()
  await drawer().getByText("$11.640",{exact:true}).first().waitFor()
  await drawer().getByText("Cerrar",{exact:true}).click()
  await page.close()
  await open("/vendedores#catalog")
  await page.getByLabel("Cliente para cotizar").selectOption("43")
  await page.locator(".draft-open:enabled").filter({hasText:"Borrador · 0"}).waitFor()
  await page.getByLabel("Cliente para cotizar").selectOption("42")
  await page.locator(".draft-open:enabled").filter({hasText:"Borrador · 1"}).click()
  await drawer().getByText("$11.640",{exact:true}).first().waitFor()
  await drawer().getByText("Editar",{exact:true}).click()
  await drawer().getByLabel("Unidades").fill("26")
  await drawer().getByText("Guardar en borrador").click()
  await drawer().getByText(/Stock insuficiente/).waitFor()
  await drawer().getByText("Cerrar",{exact:true}).click()
  console.log("PASS offline drafts, isolation, prices, reload and stock alerts")
  await page.getByRole("button",{name:"Menú",exact:true}).click()
  await page.locator('.sales-drawer a[href="#agenda"]').click()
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
  if(page&&!page.isClosed())console.error(page.url(),(await page.locator("body").innerText()).slice(0,500))
  throw e
} finally {
  await browser?.close()
  server.kill()
}
