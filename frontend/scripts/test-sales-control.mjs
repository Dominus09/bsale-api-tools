// node --experimental-strip-types scripts/test-sales-control.mjs
import assert from "node:assert/strict"
import {coverage,groups,issues,total,quantities,reportRows,precisionCounts} from "../app/(dashboard)/analitica/control-ventas/model.ts"
const one={day:"2025-01-01",kind:1,status:"complete",expected:1,stored:1,listed:1,docs:1,gross:120,net:100}
const nc={...one,kind:9,gross:12,net:10}
assert.deepEqual(total([one,nc]),{docs:2,gross:108,net:90})
assert.equal(total([nc],false).net,10)
assert.equal(total([one,{...nc,net:null}]).net,null)
const empty={...one,kind:6,expected:0,stored:0,listed:0,docs:0,gross:0,net:0}
assert.deepEqual(issues(empty),[])
for(const change of [{status:null},{status:"blocked"},{status:"loading"},{listed:1},{stored:1},{mismatch:1},{incomplete:1},{net:null}]){
  assert.ok(issues({...empty,...change}).length)
}
const rows=["04","03","02","01"].flatMap(d=>[one,empty,nc].map(r=>({...r,day:"2025-01-"+d})))
rows[6].status=null
rows[5].zeros=[123]
const result=coverage({rows,today:"2025-01-04"})
assert.equal(result.through,"2025-01-01")
assert.equal(result.gaps.length,1)
assert.equal(result.zeros[0].key,"2025-01-03")
assert.equal(groups(rows,true)[0].net,360)
console.log("PASS coverage, gaps, empty dates, warnings, gross, net and credit notes")
const voucher={...one,kind:25,units:7}
const sale={...one,units:15}
const price={...nc,units:0,adjustments:1}
assert.equal(quantities([voucher,sale,price]),22)
assert.equal(quantities([voucher,sale,{...nc,units:5}]),17)
assert.equal(quantities([sale,{...nc,unknown_units:1}]),null)
assert.equal(total([voucher,sale,price]).gross,228)
assert.ok(issues({...voucher,review:1}).length)

const manual={...one,kind:10,units:2.123,commercial_gross:120.400001,commercial_net:100.4,precision_docs:1}
assert.deepEqual(issues({...manual,review:1}),["1 boleta manual excluida por folio repetido o ausente"])
assert.deepEqual(issues({...manual,review:2}),["2 boletas manuales excluidas por folio repetido o ausente"])
assert.deepEqual(issues({...voucher,review:1}),["1 vale por revisar, excluido"])
const updated={...sale,commercial_gross:120,commercial_net:100,stale_precision:1}
const returned={...nc,units:1,commercial_gross:12.1,commercial_net:10.1,precision_docs:1}
const snapshot={
  start:"2025-01-01",today:"2025-01-03",
  rows:["01","02","03"].flatMap(d=>[manual,updated,{...empty,units:0},returned,voucher].map(r=>({...r,day:"2025-01-"+d})))
}
const commercial=reportRows(snapshot,true)
const tax=reportRows(snapshot,false)
assert.equal(commercial.legacy,false)
assert.deepEqual(commercial.types,[1,6,9,10,25])
assert.deepEqual(tax.types,[1,6,9,10])
assert.equal(tax.rows.some(r=>r.kind===25),false)
assert.equal(commercial.rows.filter(r=>r.kind===10).length,3)
assert.equal(tax.rows.filter(r=>r.kind===10).length,3)
assert.deepEqual(total(tax.rows),{docs:9,gross:684,net:570})
assert.deepEqual(total(commercial.rows),{docs:12,gross:1045,net:871})
assert.deepEqual(total(commercial.rows.filter(r=>r.kind===10)),{docs:3,gross:361,net:301})
assert.deepEqual(precisionCounts(commercial.rows),{used:6,stale:3})
assert.deepEqual(precisionCounts(commercial.rows.filter(r=>r.kind===10)),{used:3,stale:0})
assert.equal(groups(commercial.rows,true)[0].gross,1045)
assert.equal(groups(commercial.rows)[0].gross,348)
assert.equal(quantities(commercial.rows).toFixed(3),"69.369")
assert.equal(quantities(tax.rows).toFixed(3),"48.369")
assert.equal(total([{...one,gross:2.3},{...nc,gross:1.8}]).gross,1)
assert.equal(total([{...one,gross:1.8},{...nc,gross:2.3}]).gross,-1)
assert.equal(total([{...one,net:1.499999}]).net,1)
assert.equal(total([...Array(100).fill({...one,net:100000000}),{...one,net:1.499999}]).net,10000000001)
const nullAmount=reportRows({...snapshot,rows:[{...manual,commercial_net:null,commercial_gross:0}]},true).rows.find(r=>r.day===manual.day&&r.kind===10)
assert.equal(nullAmount.net,null)
assert.equal(nullAmount.gross,0)
assert.equal(manual.gross,120)

const old={...snapshot,rows:snapshot.rows.filter(r=>r.kind!==10)}
assert.equal(reportRows(old,true).legacy,true)
const missingType={...snapshot,rows:snapshot.rows.filter(r=>r.kind!==10||r.day!=="2025-01-02")}
const missingDay={...snapshot,rows:snapshot.rows.filter(r=>r.day!=="2025-01-02")}
for(const filter of [true,false]){
  for(const partial of [missingType,missingDay]){
    const report=reportRows(partial,filter)
    const audit=coverage({...partial,rows:report.rows})
    assert.equal(report.legacy,false)
    assert.equal(audit.through,"2025-01-01")
    assert.deepEqual(audit.gaps.map(g=>g.key),["2025-01-02"])
    assert.ok(issues(audit.gaps[0].items.find(r=>r.kind===10)).includes("Sin descarga"))
    assert.equal(total(report.rows).gross,null)
    assert.equal(quantities(report.rows),null)
  }
}
console.log("PASS manual receipts, commercial and tax views, Excel precision, rounding, missing types and dates")
