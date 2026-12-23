import assert from "node:assert/strict"
import { test } from "node:test"
import {
  dashboardRedirect,
  isLabelsOnlyRole,
  LABELS_PATH,
  setLabelCompany,
  SUPERMARKET_LIST,
} from "./label-access.ts"

test("la cuenta de etiquetas queda en Supermercado aunque la sesión anterior usara otra empresa", () => {
  const values = new Map([["company_id", "1"]])
  setLabelCompany({ setItem: (key, value) => values.set(key, value) })
  assert.equal(values.get("company_id"), "3")
  assert.equal(values.get("company_name"), "La Quillotana SpA")
  assert.equal(SUPERMARKET_LIST.id, 12)
  assert.equal(isLabelsOnlyRole(" ETIQUETAS "), true)
  assert.equal(isLabelsOnlyRole("otras_etiquetas"), false)
})

test("el rol etiquetas solo puede montar la ruta exacta del generador", () => {
  for (const url of ["/dashboard", "/admin/usuarios-accesos", "/sucursales/etiquetas2",
    "/sucursales/etiquetas/historial", "/company-selector", "/"]) {
    assert.equal(dashboardRedirect("etiquetas", url, "1"), LABELS_PATH)
  }
  assert.equal(dashboardRedirect("etiquetas", LABELS_PATH, null), null)
  assert.equal(dashboardRedirect("etiquetas", LABELS_PATH + "/", "3"), null)
})

test("otros perfiles conservan su selector y navegación habitual", () => {
  for (const role of ["operativo", "adm", "finanzas", "gerencia"]) {
    assert.equal(dashboardRedirect(role, "/dashboard", null), "/company-selector")
    assert.equal(dashboardRedirect(role, "/dashboard", "2"), null)
    assert.equal(dashboardRedirect(role, LABELS_PATH, "1"), null)
  }
})
