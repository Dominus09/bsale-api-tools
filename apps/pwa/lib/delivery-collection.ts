/** Forma de pago DECLARATIVA (Operativa 2.0). Sin montos. */

export type PaymentMethod =
  | "cash"
  | "transfer_declared"
  | "cash_and_transfer"
  | "check_declared"
  | "pending"
  | "not_applicable"

export const PAYMENT_METHODS: ReadonlyArray<{ value: PaymentMethod; label: string }> = [
  { value: "cash", label: "Efectivo" },
  { value: "transfer_declared", label: "Transferencia informada" },
  { value: "cash_and_transfer", label: "Efectivo + transferencia" },
  { value: "check_declared", label: "Cheque recibido" },
  { value: "pending", label: "Pago pendiente" },
  { value: "not_applicable", label: "Sin cobro / No aplica" },
]

export function paymentMethodLabel(method: string | null | undefined): string {
  const m = String(method || "")
  return PAYMENT_METHODS.find((x) => x.value === m)?.label || m || "—"
}

/** True si la fila es del flujo declarativo (sin monto inventado). */
export function isDeclarativeCollection(row: {
  declared_amount?: number | null
  method?: string | null
}): boolean {
  return row.declared_amount == null
}

export function validatePaymentMethod(method: string | null | undefined): string | null {
  if (!method || !PAYMENT_METHODS.some((m) => m.value === method)) {
    return "Seleccione cómo pagó el cliente"
  }
  return null
}

/** @deprecated legado con montos — conservado para tests históricos. */
export type PaymentRow = {
  key: string
  method: PaymentMethod | string
  amount: string
  note: string
}

/** @deprecated */
export function parseAmount(raw: string): number | null {
  const t = String(raw || "").trim()
  if (!t) return null
  const cleaned = t
    .replace(/\$/g, "")
    .replace(/\s/g, "")
    .replace(/\./g, "")
    .replace(/,/g, "")
  if (!cleaned || !/^-?\d+$/.test(cleaned)) return null
  const n = Number(cleaned)
  return Number.isFinite(n) ? n : null
}

/** @deprecated */
export function sumDeclared(rows: PaymentRow[]): number {
  return rows.reduce((acc, r) => {
    if (r.method === "not_applicable") return acc
    const n = parseAmount(r.amount)
    return acc + (n != null && n > 0 ? n : 0)
  }, 0)
}

/** @deprecated */
export function pendingBalance(documentTotal: number, rows: PaymentRow[]): number {
  return Math.max(0, Math.round((documentTotal - sumDeclared(rows)) * 100) / 100)
}

/** @deprecated */
export function validateMixedPayments(
  documentTotal: number,
  rows: PaymentRow[],
): string | null {
  if (!rows.length) return "Agregue al menos una forma de pago"
  let sum = 0
  for (const r of rows) {
    const n = parseAmount(r.amount)
    if (r.method === "not_applicable") {
      if (n != null && n > 0) return "No corresponde no admite monto positivo"
      continue
    }
    if (n == null || n < 0) return "Monto inválido en una forma de pago"
    sum += n
  }
  if (sum - documentTotal > 0.009) {
    return "La suma de montos supera el total del documento"
  }
  return null
}

/** @deprecated */
export function newPaymentRow(partial?: Partial<PaymentRow>): PaymentRow {
  return {
    key: `pay-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
    method: (partial?.method as PaymentMethod) || "cash",
    amount: partial?.amount ?? "",
    note: partial?.note ?? "",
  }
}

type VisitRow = Record<string, unknown>
type PayDocument = {
  related_document_id?: number | null
  document_type?: string | null
  document_number?: number | null
  document_total?: number | null
  payment_method?: string | null
}

export function withoutDelivery(status: unknown) {
  return status === "none" || status === "skipped"
}

export function paymentCards(
  docs: PayDocument[],
  results: VisitRow[],
  collections: VisitRow[],
  confirmed: ReadonlyMap<number, PaymentMethod>,
) {
  return docs.map((doc) => {
    const id = Number(doc.related_document_id)
    const matches = results.filter((row) => Number(row.related_document_id) === id)
    const result = matches[0]
    const resultId = Number(result?.id)
    const status = String(result?.result_status ?? "")
    const ready = Number.isSafeInteger(id) && id > 0 &&
      matches.length === 1 && Number.isSafeInteger(resultId) && resultId > 0 &&
      docs.filter((d) => Number(d.related_document_id) === id).length === 1 &&
      results.filter((r) => Number(r.id) === resultId).length === 1 &&
      ["full", "partial", "none", "skipped"].includes(status)
    const saved = ready ? collections.filter((c) => Number(c.document_result_id) === resultId) : []
    // No sustituir desde el flujo declarativo una cobranza con montos o ya verificada.
    const locked = saved.length > 1 || saved.some((row) =>
      row.declared_amount != null || row.verified_amount != null ||
      validatePaymentMethod(String(row.method || "")) != null,
    )
    const methods = saved.map((row) => String(row.method || "")).filter(Boolean)
    const local = ready && !locked ? confirmed.get(resultId) : null
    const effective = local ? [local] : methods
    const mismatch = withoutDelivery(status) && effective.some((method) => method !== "not_applicable")
    return {
      resultId: ready ? resultId : null,
      label: `${doc.document_type || "Documento"} ${doc.document_number ?? "—"}`,
      total: typeof doc.document_total === "number" && Number.isFinite(doc.document_total) ? doc.document_total : null,
      expected: String(doc.payment_method ?? "").trim(),
      status, locked, mismatch,
      done: ready && !mismatch && (withoutDelivery(status) || effective.length > 0),
      methods: effective,
    }
  })
}

export function confirmedPayment(
  response: VisitRow, visitId: number, resultId: number, method: PaymentMethod,
) {
  const row = response?.collection as VisitRow | null
  return response?.persisted === true && row?.method === method &&
    Number(row.document_result_id) === resultId &&
    (row.visit_id == null || Number(row.visit_id) === visitId)
}
