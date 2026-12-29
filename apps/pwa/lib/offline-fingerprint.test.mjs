import assert from "node:assert/strict"
import { describe, it } from "node:test"
import {
  buildOfflineFingerprint,
  canReuseOfflineSnapshot,
  canReuseStopDetails,
  fingerprintKey,
  fingerprintsEqual,
  hasReliablePickingIdentity,
  pickingIdentityChanged,
} from "./offline-fingerprint.ts"

describe("offline-fingerprint", () => {
  it("igualdad por picking_id/version y volúmenes", () => {
    const a = buildOfflineFingerprint({
      planId: 10,
      pickingId: 55,
      pickingVersion: 3,
      clients: 12,
      documents: 20,
    })
    const b = buildOfflineFingerprint({
      planId: 10,
      pickingId: 55,
      pickingVersion: "3",
      clients: 12,
      documents: 20,
    })
    assert.equal(fingerprintsEqual(a, b), true)
    assert.ok(fingerprintKey(a).includes("pk55"))
  })

  it("cambio de picking exige re-descarga", () => {
    const prev = buildOfflineFingerprint({
      planId: 10,
      pickingId: 55,
      pickingVersion: 3,
      clients: 12,
      documents: 20,
    })
    const next = buildOfflineFingerprint({
      planId: 10,
      pickingId: 55,
      pickingVersion: 4,
      clients: 12,
      documents: 20,
    })
    assert.equal(pickingIdentityChanged(prev, next), true)
    assert.equal(fingerprintsEqual(prev, next), false)
  })

  it("truncado >80 clientes queda marcado", () => {
    const fp = buildOfflineFingerprint({
      planId: 1,
      pickingId: 1,
      pickingVersion: 1,
      clients: 90,
      documents: 100,
      truncated: true,
    })
    assert.equal(fp.truncated, true)
  })

  it("sin picking_id/version no declara snapshot reutilizable solo por conteos", () => {
    const a = buildOfflineFingerprint({
      planId: 1,
      pickingId: null,
      pickingVersion: null,
      clients: 10,
      documents: 20,
    })
    const b = buildOfflineFingerprint({
      planId: 1,
      pickingId: null,
      pickingVersion: null,
      clients: 10,
      documents: 20,
    })
    assert.equal(hasReliablePickingIdentity(a), false)
    assert.equal(fingerprintsEqual(a, b), true)
    assert.equal(canReuseOfflineSnapshot(a, b), false)
    assert.equal(pickingIdentityChanged(a, b), true)
  })
})

it("refresca ficha si gerencia cambia el orden o anula una visita sin cambiar el picking", () => {
  const a = { customer_key: "id:1", route_order: 1, visit_id: 42, attention_status: "completed" }
  const b = { customer_key: "id:2", route_order: 2 }
  assert.equal(canReuseStopDetails([a, b], [a, b]), true)
  assert.equal(canReuseStopDetails([a, b], [{ ...a, visit_id: null, attention_status: "pending" }, b]), false)
  assert.equal(canReuseStopDetails([a, b], [{ ...b, route_order: 1 }, { ...a, route_order: 2 }]), false)
  assert.equal(canReuseStopDetails([a, b], [a, a]), false)
})
