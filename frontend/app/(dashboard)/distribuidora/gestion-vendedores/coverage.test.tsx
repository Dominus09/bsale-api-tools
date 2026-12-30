import { renderToStaticMarkup } from "react-dom/server"
import { describe, it, expect } from "vitest"
import { CoverageSummary } from "./coverage"
import {
  assign, direct, filterRows, frequency, initial, netTotal, priority, reconcile, rowsFor, validatePlan,
  type Customer, type Plan, type Report,
} from "./coverage-model"

const sellers = [{code:"a",name:"Titular A"},{code:"b",name:"Reemplazo B"}]
const cutoff="2027-03-31"
const sample: Customer = {
  id:1, name:"Tienda ficticia", city:"Zona Norte", address:"Dirección privada", day:"martes",
  phone_only:false, has_phone:false, days:4, months:3, days30:1,
  last:"2027-03-02", previous:"2027-02-23", net:2_000_000,
}
const report: Report = {
  seller:"a", start:"2026-12-01", cutoff, closed:120,expected:120,in_progress:true,supplementary_complete:true,
  items:[sample,
    {...sample,id:2,name:"Otro negocio",days:1,months:1,previous:null,has_phone:true,net:1_000_000},
    {...sample,id:3,name:"Sin datos",days:0,months:0,days30:0,last:null,previous:null,net:null},
  ],
}
const saved: Plan = {
  version:1,seller:"a",cutoff,start:"2027-04-02",returnDate:"",
  clients:[{id:1,sector:"Costa",assignee:"b"},{id:2,sector:"Centro",assignee:direct}],
}
const {plan} = reconcile(report, cutoff,saved)
const rows = rowsFor(report,plan)

describe("Cobertura temporal de cartera",()=>{
  it("cuenta días y meses distintos y respeta los límites de 30 y 45 días",()=>{
    expect(frequency(sample,cutoff)).toBe("Frecuentes")
    expect(frequency({...sample,days:3},cutoff)).toBe("Repetición")
    expect(frequency({...sample,months:2},cutoff)).toBe("Repetición")
    expect(frequency({...sample,last:"2027-03-01"},cutoff)).toBe("Repetición")
    expect(frequency({...sample,last:"2027-02-15",days:1},cutoff)).toBe("Compra única")
    expect(frequency({...sample,last:"2027-02-14",days:1},cutoff)).toBe("En pausa")
    expect(frequency(report.items[2],cutoff)).toBe("Sin compra")
  })
  it("suma prioridad por monto reciente sin contar dos veces al frecuente",()=>{
    const focused=filterRows(rows,{...initial,frequency:priority})
    expect(focused.map(r=>[r.id,r.byAmount])).toEqual([[1,false],[2,true]])
    for(const changes of [{days30:0,last:"2027-03-01"},{net:999_999},{net:null}]) {
      const changed={...report,items:[{...report.items[1],...changes}]}
      expect(rowsFor(changed,plan)[0].priority).toBe(false)
    }
  })
  it("guarda el criterio, permite priorizar solo por frecuencia y rechaza límites imposibles",()=>{
    const thresholds = {days:5, months:2, amount:0}
    const draft=validatePlan({...plan,thresholds},sellers,cutoff)
    const updated=reconcile(report,cutoff,draft).plan
    expect(updated.thresholds).toEqual(thresholds)
    expect(rowsFor(report,updated).filter(c=>c.priority)).toHaveLength(0)
    expect(rowsFor(report,{...updated,thresholds:{...updated.thresholds!,days:4}}).filter(c=>c.priority)).toHaveLength(1)
    for (const bad of [{days:0},{months:5},{amount:-1}]) {
      expect(()=>validatePlan({...plan,thresholds:{...thresholds,...bad}},sellers,cutoff)).toThrow()
    }
  })
  it("separa contacto y reserva a los 45 días y no suma montos parciales",()=>{
    const changed = {...report,items:[sample,
      {...sample,id:2,days:1,months:1,last:"2027-02-15",days30:0,net:20_000},
      {...sample,id:3,days:1,months:1,last:"2027-02-14",days30:0,net:null},
    ]}
    const all=rowsFor(changed,plan)
    expect(filterRows(all,{...initial,frequency:"Solo contacto"}).map(r=>r.id)).toEqual([2])
    expect(filterRows(all,{...initial,frequency:"Reserva"}).map(r=>r.id)).toEqual([3])
    expect(filterRows(rows,{...initial,frequency:"Reserva"}).map(r=>r.id)).toEqual([3])
    expect(netTotal(all)).toBeNull()
    expect(netTotal(all.slice(0,2))).toBe(2_020_000)
    expect(netTotal([])).toBeNull()
  })
  it("cruza el plan por titular e ID, conserva las excepciones y deja altas sin asignar",()=>{
    const old={...saved,clients:[...saved.clients,{id:4,sector:"Isla",assignee:"b"}]}
    const next=reconcile({...report,cutoff:"2027-04-01"},cutoff,old)
    expect(next).toMatchObject({added:1,removed:1})
    expect(next.plan.cutoff).toBe("2027-04-01")
    expect(next.plan.clients).toEqual([...saved.clients,{id:3,sector:"Zona Norte",assignee:""}])
    expect(()=>reconcile({...report,seller:"b"},cutoff,old)).toThrow()
    expect(()=>reconcile({...report,items:[]},cutoff,old)).toThrow()
  })
  it("valida los archivos privados y rechaza cruces inválidos, fechas imposibles y destinos inactivos",()=>{
    const parse=(file: unknown)=>validatePlan(file,sellers,cutoff)
    expect(parse(JSON.parse(JSON.stringify(plan)))).toEqual(plan)
    for(const change of [
      {version:2},{cutoff:"2027-04-01"},{seller:"inactivo"},{start:"2027-02-29"},
      {returnDate:saved.start},{clients:[...saved.clients,saved.clients[0]]},
      ...["a","inactivo"].map(assignee=>({clients:[{...saved.clients[0],assignee}]})),
    ]) expect(()=>parse({...saved,...change})).toThrow()
    expect(JSON.stringify(plan)).not.toContain(sample.name)
  })
  it("reemplaza solo los resultados visibles, sin perder las decisiones en otras fichas",()=>{
    const selected=filterRows(rows,{...initial,query:"direccion",missing:true,assignee:"b",frequency:"Frecuentes",sector:"Costa"})
    expect(selected.map(r=>r.id)).toEqual([1])
    expect(assign(plan,selected,"").clients.map(c=>c.assignee)).toEqual(["",direct,""])
    expect(plan.clients[0].assignee).toBe("b")
  })
  it("informe gerencial con fecha de regreso abierta, detalle filtrado y sin direcciones",()=>{
    const html=renderToStaticMarkup(<CoverageSummary report={report} plan={plan} rows={rows}
      team={[...sellers,{code:direct,name:"Atención directa"},{code:"",name:"Por definir"}]}
      owner="Titular A" selection={rows.slice(0,1)}/>)
    expect(html).toContain("por confirmar")
    expect(html).toContain("1 por definir")
    expect(html).toContain("Datos preliminares")
    expect(html).toContain("Prioridad comercial")
    expect(html).toContain("2.000.000")
    expect(html).toContain(sample.name)
    expect(html).not.toContain("Otro negocio")
    expect(html).not.toContain(sample.address)
  })
})
