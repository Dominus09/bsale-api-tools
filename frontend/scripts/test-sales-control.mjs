// node --experimental-strip-types scripts/test-sales-control.mjs
import assert from "node:assert/strict"
import {coverage,groups,issues,total} from "../app/(dashboard)/analitica/control-ventas/model.ts"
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
const {quantities}=await import("../app/(dashboard)/analitica/control-ventas/model.ts")
const voucher={...one,kind:25,units:7}
const sale={...one,units:15}
const price={...nc,units:0,adjustments:1}
assert.equal(quantities([voucher,sale,price]),22)
assert.equal(quantities([voucher,sale,{...nc,units:5}]),17)
assert.equal(quantities([sale,{...nc,unknown_units:1}]),null)
assert.equal(total([voucher,sale,price]).gross,228)
assert.ok(issues({...voucher,review:1}).length)
