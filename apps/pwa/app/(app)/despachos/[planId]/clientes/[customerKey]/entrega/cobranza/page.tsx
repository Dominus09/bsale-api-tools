"use client"

import Link from "next/link"
import { useRouter } from "next/navigation"
import { useRef, useState } from "react"
import { ApiError, declareVisitPaymentMethod } from "@/lib/api"
import { DeliveryStepChrome } from "@/components/delivery-step-chrome"
import {
  PAYMENT_METHODS,
  confirmedPayment,
  paymentCards,
  withoutDelivery,
  type PaymentMethod,
} from "@/lib/delivery-collection"
import { buildEntregaHref, deliveryProgress, moneyCLP } from "@/lib/delivery-flow"
import { useDeliveryParams } from "@/lib/use-delivery-params"
import { paymentMethodLabel } from "@/lib/delivery-labels"
import styles from "./payment.module.css"
import { useVisitSession, type VisitSession } from "@/lib/use-visit-session"

function PaymentIcon({ method }: { method: PaymentMethod }) {
  const paths: Record<PaymentMethod, React.ReactNode> = {
    cash: <><rect x="3" y="6" width="18" height="12" rx="2"/><circle cx="12" cy="12" r="2.5"/><path d="M6 12h1m10 0h1"/></>,
    transfer_declared: <><path d="M3 8h17m-4-4 4 4-4 4M21 16H4m4-4-4 4 4 4"/></>,
    cash_and_transfer: <><rect x="3" y="4" width="14" height="9" rx="2"/><circle cx="10" cy="8.5" r="1.8"/><path d="M6 18h15m-4-4 4 4-4 4"/></>,
    check_declared: <><rect x="3" y="5" width="18" height="14" rx="2"/><path d="M6 9h7M6 15h3m3 0 2 2 4-4"/></>,
    pending: <><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></>,
    not_applicable: <><circle cx="12" cy="12" r="9"/><path d="m6 6 12 12"/></>,
  }
  return <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">{paths[method]}</svg>
}

const hints: Record<PaymentMethod, string> = {
  cash: "Recibiste el dinero",
  transfer_declared: "Falta verificarla",
  cash_and_transfer: "Usó ambos medios",
  check_declared: "Falta validarlo",
  pending: "Quedó por pagar",
  not_applicable: "No corresponde cobrar",
}

export default function EntregaCobranzaPage() {
  const { planId, customerKey } = useDeliveryParams()
  const session = useVisitSession(planId, customerKey)
  if (session.loading) return <div className="empty">Cargando pagos…</div>
  if (session.error || (session.canOperateActive && session.activeVisit?.id !== session.visitDetail?.visit?.id)) {
    return <div className="stack-gap">
      <div role="alert" className="banner banner-error">{session.error || "Falta consultar los pagos de esta visita."}</div>
      <button type="button" className="btn btn-primary" onClick={session.reload}>Volver a consultar</button>
    </div>
  }
  if (!session.canOperateActive || !session.activeVisit || !session.visitDetail) {
    return <div className="stack-gap">
      <div className="banner banner-info">
        {session.adminReviewPending
          ? "Existe una visita anterior pendiente de revisión administrativa."
          : "Visita no activa."}
      </div>
      <Link href={buildEntregaHref(planId, customerKey, "ficha")} className="btn btn-primary">
        Ir a ficha
      </Link>
    </div>
  }
  return <PaymentEditor key={session.activeVisit.id} session={session} visit={session.visitDetail}
    planId={planId} customerKey={customerKey} />
}

function PaymentEditor({ session, visit, planId, customerKey }: {
  session: VisitSession
  visit: NonNullable<VisitSession["visitDetail"]>
  planId: number
  customerKey: string
}) {
  const router = useRouter()
  const docsHref = buildEntregaHref(planId, customerKey, "documentos")
  const [confirmed, setConfirmed] = useState<Map<number, PaymentMethod>>(() => new Map())
  const [editing, setEditing] = useState<number | null>(null)
  const [saving, setSaving] = useState<PaymentMethod | null>(null)
  const [err, setErr] = useState("")
  const busy = useRef(false)
  const lastTap = useRef(0)
  const cards = paymentCards(session.documents, visit.documents, visit.collections, confirmed)
  const reviewed = cards.filter((card) => card.done).length
  const current = editing ?? cards.findIndex((card) => !card.done)
  const { allSaved } = deliveryProgress(session.documents, session.documentCount, visit.documents, visit.lines)
  const incomplete = !allSaved || cards.some((card) => !card.resultId)
  const nothingDelivered = !incomplete && cards.every((card) => withoutDelivery(card.status))
  const ready = !incomplete && !nothingDelivered && reviewed === cards.length && !saving && !err && editing == null

  async function saveDoc(index: number, method: PaymentMethod) {
    const card = cards[index]
    const resultId = card.resultId
    if (busy.current || saving || incomplete || err || !resultId || card.locked || index !== current || card.methods.includes(method)) return
    if (withoutDelivery(card.status) && method !== "not_applicable") return
    // Evitar que el segundo toque termine en la tarjeta siguiente al plegar el folio.
    const now = Date.now()
    if (now - lastTap.current < 450) return
    lastTap.current = now
    busy.current = true
    setSaving(method)
    try {
      const response = await declareVisitPaymentMethod(planId, visit.visit.id, {
        document_result_id: resultId,
        method,
        document_amount: card.total,
        note: null,
      })
      if (!confirmedPayment(response, visit.visit.id, resultId, method)) {
        throw new Error("Respuesta sin confirmación")
      }
      setConfirmed((prev) => new Map(prev).set(resultId, method))
      setEditing(null)
    } catch (error) {
      setErr(error instanceof ApiError && ((error.status >= 400 && error.status < 500) || /migración 0(59|60)/i.test(error.message))
        ? error.message
        : `No pudimos confirmar el registro de ${card.label}. Revisa lo guardado con conexión antes de repetir.`)
    } finally {
      busy.current = false
      setSaving(null)
    }
  }

  return (
    <DeliveryStepChrome
      clientName={session.clientName}
      step={2}
      title="Paso 2 · Forma de pago"
      backHref={docsHref}
      footer={
        err ? <>
          <div role="alert" className="banner banner-error">{err}</div>
          <button type="button" className="btn btn-primary" onClick={session.reload}>Revisar lo guardado</button>
        </> : incomplete ? <Link href={docsHref} className="btn btn-primary">Revisar entrega</Link> :
        nothingDelivered ? <Link href={buildEntregaHref(planId, customerKey, "incidencia")} className="btn btn-primary">Registrar incidencia</Link> :
        <button type="button" className="btn btn-primary" disabled={!ready}
          onClick={() => router.push(buildEntregaHref(planId, customerKey, "cierre"))}>
          Revisar y finalizar
        </button>
      }
    >
      <div className={styles.heading}>
        <strong>{nothingDelivered ? "Sin entrega" : ready ? "Revisa antes de seguir" : "¿Cómo pagó el cliente?"}</strong>
        <span role="status">{reviewed} de {cards.length} listos</span>
      </div>
      {incomplete && <p className="banner banner-info">Confirma la entrega de cada boleta o factura antes de registrar el pago.</p>}
      {cards.map((card, index) => {
        const open = index === current && !incomplete && !card.locked && !nothingDelivered
        const recorded = card.methods.length > 0
        const needsCheck = card.methods.some((m) => ["pending","transfer_declared","cash_and_transfer","check_declared"].includes(m))
        return <section key={card.resultId ?? "missing-" + index} className={`card ${styles.card}`}
          aria-label={card.label} aria-busy={open && !!saving}>
          <div className={styles.row}>
            <h3>{card.label}</h3>
            {card.total != null && <span>{card.status === "partial" ? "Total del documento" : "Total final"} <strong>{moneyCLP(card.total)}</strong></span>}
          </div>
          {card.status === "partial" && <p className={styles.caution}>
            Entrega parcial. Llama a tu encargado para confirmar cuánto cobrar. Aquí solo registras la forma de pago.
          </p>}
          {withoutDelivery(card.status) && <p className={styles.caution}>
            {card.mismatch
              ? "Este folio figura sin entrega y tiene un pago anterior. Revisa los productos antes de corregirlo."
              : "Sin entrega · No requiere pago"}
          </p>}
          {recorded && <div className={styles.row}>
            <strong className={needsCheck || card.mismatch ? styles.check : styles.ok}>
              {card.mismatch ? "Revisar" : "✓ Guardado"} · {card.methods.map(paymentMethodLabel).join(" · ")}
            </strong>
            {!card.locked && !incomplete && !withoutDelivery(card.status) &&
              <button type="button" className="btn btn-ghost btn-compact" disabled={!!saving || !!err}
                onClick={() => setEditing(open ? null : index)}>
                {open ? "Cancelar" : "Cambiar"}
              </button>}
          </div>}
          {!recorded && !open && !card.done && <p className={styles.note}>{card.resultId ? "Sin registrar" : "Revisar entrega"}</p>}
          {open && <>
            <p className={styles.note} role="status">
              {saving ? "Guardando…" : recorded
                ? "Elige otra forma para corregir este folio."
                : "Toca una opción para guardarla en este folio."}
            </p>
            <div className="pay-method-grid" role="group" aria-label={`Pago ${card.label}`}>
              {PAYMENT_METHODS.filter((m) => !card.mismatch || m.value === "not_applicable").map(({ value, label }) => {
                const selected = card.methods.includes(value)
                return <button key={value} type="button" aria-label={label}
                  className={`pay-method-chip ${styles.option}${selected || value === saving ? " is-selected" : ""}`}
                  aria-pressed={selected} disabled={!!saving || !!err || selected}
                  onClick={() => void saveDoc(index, value)}>
                  <PaymentIcon method={value} />
                  <span>{label}</span>
                  <small>{hints[value]}</small>
                </button>
              })}
            </div>
          </>}
        </section>
      })}
      {cards.some((card) => card.locked && card.mismatch) &&
        <p role="alert" className="banner banner-error">Consulta con administración por el pago anterior antes de cerrar.</p>}
      {ready && <p className={styles.note} role="status">
        Formas de pago guardadas. Administración verifica transferencias y cheques.
      </p>}
    </DeliveryStepChrome>
  )
}
