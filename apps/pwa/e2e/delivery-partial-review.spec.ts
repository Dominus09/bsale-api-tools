import { expect, test } from "@playwright/test"

test.use({
  viewport: { width: 360, height: 700 },
  serviceWorkers: "block",
  permissions: ["geolocation"],
  geolocation: { latitude: -33.45, longitude: -70.66 },
})

test("parcial por folio, sin cantidades, con pago pendiente y revisión de despacho", async ({ page }) => {
  const client = { customer_key: "777", client_name: "Comercial de ejemplo", fantasy_name: "Almacén de prueba" }
  const doc = {
    related_document_id: 123, document_type: "Factura", document_number: 321, document_total: 6900,
    products: [{ source_detail_id: 456, product_name: "Agua de ejemplo", unidades: 24, units_per_box: 12 }],
  }
  const visit = { id: 41, dispatch_plan_id: 206, customer_key: "777", status: "in_progress", version: 1, closure_review_status: "" }
  const documents: Record<string, unknown>[] = []
  const collections: Record<string, unknown>[] = []
  const requests: Record<string, unknown>[] = []
  await page.addInitScript(() => {
    localStorage.setItem("pwa_token", "token-de-prueba")
    localStorage.setItem("pwa_user_id", "17")
    localStorage.setItem("pwa_email", "chofer@example.test")
  })
  await page.route("**/*", async (route) => {
    const req = route.request()
    const url = new URL(req.url())
    if (url.hostname !== "127.0.0.1") return route.abort()
    const path = url.pathname
    if (!path.startsWith("/api-upstream/")) return route.continue()
    const send = (json: unknown) => route.fulfill({ json })
    if (path.endsWith("/auth/me")) return send({
      id: 17, profiles: ["chofer"], has_pwa_access: true, email: "chofer@example.test",
    })
    if (path.endsWith("/clientes/777")) return send({
      p4: { tables_ready: true }, client, documents: [doc], document_count: 1, latest_visit: visit,
      active_visit: visit.status === "in_progress" ? visit : null,
      last_closed_visit: visit.status === "partial" ? visit : null,
    })
    if (path.endsWith("/visitas/41")) return send({ visit, documents, collections, lines: [], evidence: [] })
    if (req.method() !== "POST") return send({})
    const body = req.postDataJSON()
    requests.push(body)
    if (path.endsWith("/documentos/confirmar")) {
      const result = { ...doc, id: 99, result_status: "partial", quantity_review_pending: true }
      documents.push(result)
      return send({ document_result: result, persisted: true, visit_version: ++visit.version })
    }
    if (path.endsWith("/forma-pago")) {
      const collection = { ...body, visit_id: visit.id, id: 10, declared_amount: null }
      collections.push(collection)
      return send({ collection, persisted: true, visit_version: ++visit.version })
    }
    if (path.endsWith("/finalize")) {
      visit.status = body.status
      visit.closure_review_status = "pending_review"
      return send({ visit, persisted: true, finalized: true, closure_review_status: "pending_review" })
    }
    if (path.endsWith("/reporte-whatsapp")) {
      return send({ report_text: `🟡 QUILLOTANA | ENTREGA PARCIAL\n🏪 ${body.client_name}\nFactura 321`, share: {} })
    }
    return send({})
  })

  await page.goto("/despachos/206/clientes/777")
  await expect(page.getByText("No pude entregar", { exact: true })).toBeVisible()
  const closed = page.getByRole("link", { name: "Local cerrado", exact: true })
  const rejected = page.getByRole("link", { name: "Pedido rechazado", exact: true })
  await expect(closed).toBeHidden()
  await expect(rejected).toBeHidden()
  await page.getByText("No pude entregar", { exact: true }).click()
  await expect(closed).toBeVisible()
  await expect(rejected).toBeVisible()
  await expect(closed).toHaveAttribute("href", /incidencia\?reason=closed_store$/)
  await expect(rejected).toHaveAttribute("href", /incidencia\?reason=rejected_order$/)

  // Un enlace antiguo por producto tampoco debe permitir ingresar cantidades.
  await page.goto("/despachos/206/clientes/777/entrega/documentos/123")
  const button = (name: string) => page.getByRole("button", { name, exact: true })
  await expect(button("Entrega completa")).toBeVisible()
  await expect(button("Entrega parcial")).toBeVisible()
  await expect(page.getByRole("group", { name: "Factura 321" }).getByRole("button")).toHaveCount(2)
  await expect(page.locator("input,textarea,select")).toHaveCount(0)
  await expect(page.getByText(/Modo detallado|No entregado/i)).toHaveCount(0)
  await expect(button("Continuar a forma de pago")).toBeDisabled()
  page.once("dialog", (dialog) => dialog.dismiss())
  await button("Entrega parcial").click()
  expect(requests).toHaveLength(0)
  page.once("dialog", (dialog) => dialog.accept())
  await button("Entrega parcial").click()
  await expect(page.getByText("Despacho revisará la diferencia.")).toBeVisible()
  expect(requests).toHaveLength(1)
  expect(requests[0]).toMatchObject({ related_document_id: 123, expected_version: 1, mode: "partial_review" })
  expect(requests[0]).not.toHaveProperty("difference_lines")
  expect(requests[0]).not.toHaveProperty("rest_delivered_confirmed")
  await page.reload()
  await button("Continuar a forma de pago").click()
  await expect(page.getByText(/llama a tu encargado/i)).toBeVisible()
  await button("Pago pendiente").click()
  await button("Revisar y finalizar").click()
  expect(requests[1]).toMatchObject({ document_result_id: 99, method: "pending" })
  expect(requests[1]).not.toHaveProperty("declared_amount")
  await expect(page.getByText("Entrega parcial", { exact: true })).toBeVisible()
  await button("Finalizar entrega").click()
  await expect(page).toHaveURL(/resultado\?visitId=41/)
  expect(requests[2]).toMatchObject({ expected_version: 3, status: "partial", delivery_observations: null })
  await expect(page.getByText("Diferencias pendientes de revisión")).toBeVisible()
  await expect(page.locator(".report-pre")).toContainText("🏪 Almacén de prueba")
  expect(requests.slice(3)).toEqual([{ client_name: "Almacén de prueba" }])
})
