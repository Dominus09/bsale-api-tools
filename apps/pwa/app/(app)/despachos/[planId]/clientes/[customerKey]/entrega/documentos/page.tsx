"use client"

import Link from "next/link"
import { useRouter } from "next/navigation"
import { useMemo, useRef, useState } from "react"
import { DeliveryStepChrome } from "@/components/delivery-step-chrome"
import {
  ApiError,
  type DriverDocument,
  confirmVisitDocumentDelivery,
} from "@/lib/api"
import {
  buildEntregaHref,
  deliveryProgress,
  docKeyFromDocument,
  moneyCLP,
  salesDocumentLabel,
  salesDocumentTotal,
} from "@/lib/delivery-flow"
import {
  commercialProductLabel,
  productBarcodeLabel,
  productCategoryLabel,
} from "@/lib/delivery-labels"
import { breakdownBoxUnits } from "@/lib/box-units"
import { useDeliveryParams } from "@/lib/use-delivery-params"
import { useVisitSession } from "@/lib/use-visit-session"

export default function EntregaDocumentosPage() {
  const { planId, customerKey } = useDeliveryParams()
  const router = useRouter()
  const session = useVisitSession(planId, customerKey)
  const fichaHref = buildEntregaHref(planId, customerKey, "ficha")
  const [gateErr, setGateErr] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  const saving = useRef(false)
  const [reloadRequired, setReloadRequired] = useState(false)
  const [savedVersion, setSavedVersion] = useState<number | null>(null)
  const [productQ, setProductQ] = useState("")
  const [expandedKey, setExpandedKey] = useState("")

  const visitVersion =
    typeof session.visitDetail?.visit?.version === "number"
      ? session.visitDetail.visit.version
      : undefined

  const { documentsReady, perDoc, doneCount, nextDoc, allSaved, canPay } = useMemo(
    () => deliveryProgress(
      session.documents,
      session.documentCount,
      session.visitDetail?.documents ?? [],
      session.visitDetail?.lines ?? [],
    ),
    [session.documents, session.documentCount, session.visitDetail],
  )

  const needsRefresh = reloadRequired || visitVersion == null ||
    session.visitDetail?.visit?.id !== session.activeVisit?.id ||
    (savedVersion !== null && (visitVersion ?? 0) < savedVersion)

  async function confirmDocument(doc: DriverDocument, mode: "full" | "partial_review") {
    if (saving.current || busy || !documentsReady || needsRefresh ||
        !session.activeVisit || !doc.related_document_id) return
    const label = salesDocumentLabel(doc)
    const question = mode === "full"
      ? `¿Entregaste todo lo de la ${label}?`
      : `¿Confirmar entrega parcial de la ${label}?\nLlama a tu encargado antes de cobrar. Despacho revisará la diferencia.`
    if (!window.confirm(question)) return
    saving.current = true
    setBusy(true)
    setGateErr(null)
    try {
      const saved = await confirmVisitDocumentDelivery(planId, session.activeVisit.id, {
        related_document_id: doc.related_document_id,
        ...(mode === "full" ? {
          oc_document_id: doc.oc_document_id ?? null,
          document_number: doc.document_number ?? null,
          document_type: doc.document_type ?? null,
          document_total: doc.document_total ?? null,
        } : {}),
        expected_version: visitVersion,
        mode,
      })
      if (saved.persisted !== true || typeof saved.visit_version !== "number") {
        setReloadRequired(true)
        return
      }
      setSavedVersion(saved.visit_version)
      setProductQ("")
      setExpandedKey("")
      // El siguiente folio necesita la versión actualizada de la misma visita.
      await session.softReloadVisitDetail()
    } catch (e) {
      if (!(e instanceof ApiError) || e.status === 409 || e.status >= 500) {
        setReloadRequired(true)
      } else {
        setGateErr(mode === "partial_review" && e.status === 400
          ? "No pudimos registrar la parcial. Llama a tu encargado y deja la entrega abierta."
          : e.message)
      }
    } finally {
      setBusy(false)
      saving.current = false
    }
  }

  if (session.loading) return <div className="empty">Cargando documentos…</div>
  if (session.error) {
    return (
      <div className="stack-gap">
        <Link href={fichaHref} className="muted">
          ← Ficha
        </Link>
        <div className="banner banner-error">{session.error}</div>
      </div>
    )
  }

  if (!session.canOperateActive) {
    return (
      <div className="stack-gap">
        <div className="banner banner-info">
          {session.adminReviewPending
            ? "Existe una visita anterior pendiente de revisión administrativa. Consulte el resultado desde la ficha."
            : "No hay visita en atención. Inicie o retome desde la ficha."}
        </div>
        <Link href={fichaHref} className="btn btn-primary">
          Ir a ficha
        </Link>
      </div>
    )
  }

  const inconsistent = perDoc.some(({ prog }) => !prog.registrable) ||
    (doneCount === perDoc.length && !allSaved)
  if (!documentsReady || inconsistent || (!busy && needsRefresh)) {
    return (
      <div className="stack-gap">
        <div className="banner banner-info" role="status">
          {!documentsReady || inconsistent
            ? "Solo consulta. Falta comprobar documentos, montos o productos. Pide a despacho que revise los documentos."
            : "No pudimos verificar el último registro. Actualiza antes de volver a confirmar."}
        </div>
        <button
          type="button"
          className="btn btn-primary"
          onClick={() => {
            setGateErr(null)
            setReloadRequired(false)
            session.reload()
          }}
        >
          Actualizar
        </button>
        <Link href={fichaHref} className="btn btn-ghost">
          Ir a ficha
        </Link>
      </div>
    )
  }

  return (
    <DeliveryStepChrome
      clientName={session.clientName}
      step={1}
      title="Paso 1 · Pedido"
      backHref={fichaHref}
      footer={
        <>
          <div role="status" style={{ fontSize: "0.86rem", textAlign: "center" }}>
            {busy
              ? "Guardando… Espera un momento."
              : allSaved && !canPay
                ? "Sin entrega. Elige Incidencia para indicar el motivo."
                : perDoc.length === 1
                  ? (nextDoc ? `Confirma ${salesDocumentLabel(nextDoc)} para continuar` : "Documento confirmado")
                  : `${doneCount} de ${perDoc.length} confirmados${nextDoc ? " · Falta " + salesDocumentLabel(nextDoc) : ""}`}
          </div>
          {gateErr ? <div className="banner banner-error" role="alert">{gateErr}</div> : null}
          {allSaved && !canPay ? (
            <Link href={buildEntregaHref(planId, customerKey, "incidencia")} className="btn btn-secondary">
              Registrar incidencia
            </Link>
          ) : (
            <button
              type="button"
              className="btn btn-primary"
              disabled={busy || !canPay}
              onClick={() => router.push(buildEntregaHref(planId, customerKey, "cobranza"))}
            >
              Continuar a forma de pago
            </button>
          )}
        </>
      }
    >
      <p className="muted" style={{ margin: 0, fontSize: "0.9rem" }}>
        Si entregaste solo una parte, llama a tu encargado antes de cobrar.
      </p>

      <div className="stack-gap">
        {perDoc.map(({ doc, prog }, index) => {
          const key = docKeyFromDocument(doc)
          const expanded = expandedKey === key
          const q = productQ.trim().toLowerCase()
          const products = (doc.products || []).filter((p) => {
            if (!q) return true
            const label = commercialProductLabel(p).toLowerCase()
            const code = (productBarcodeLabel(p) || "").toLowerCase()
            return label.includes(q) || code.includes(q)
          })
          return (
            <div key={key} className="card doc-card">
              <div className="doc-card-top">
                <h3 style={{ fontSize: "1rem", margin: 0 }}>
                  {perDoc.length > 1 ? `${index + 1}/${perDoc.length} · ` : ""}
                  {salesDocumentLabel(doc)}
                </h3>
                <span className={`pill${prog.ok ? " pill-ok" : ""}`}>{prog.label}</span>
              </div>
              <div className="muted" style={{ fontSize: "0.85rem", marginTop: 6 }}>
                Total del documento <strong>{moneyCLP(salesDocumentTotal(doc))}</strong>
              </div>

              {!prog.complete && (prog.registered > 0 || (prog.resultStatus && prog.resultStatus !== "pending")) ? (
                <p className="banner banner-info" role="status">
                  Este folio ya tiene un registro incompleto. Llama a tu encargado para revisarlo.
                </p>
              ) : !prog.complete ? (
                <div className="doc-result-actions" role="group" aria-label={salesDocumentLabel(doc)}>
                  <button
                    type="button"
                    className="btn btn-primary"
                    disabled={busy}
                    onClick={() => void confirmDocument(doc, "full")}
                  >
                    Entrega completa
                  </button>
                  <button
                    type="button"
                    className="btn btn-secondary"
                    disabled={busy}
                    onClick={() => void confirmDocument(doc, "partial_review")}
                  >
                    Entrega parcial
                  </button>
                </div>
              ) : prog.quantityReviewPending ? (
                <p className="muted" style={{ marginBottom: 0 }}>Despacho revisará la diferencia.</p>
              ) : null}
              <button
                type="button"
                className="btn btn-ghost btn-compact"
                style={{ marginTop: 8 }}
                aria-expanded={expanded}
                onClick={() => {
                  setProductQ("")
                  setExpandedKey(expanded ? "" : key)
                }}
              >
                {expanded ? "Ocultar pedido" : "Ver pedido"}
              </button>

              {expanded ? (
                <div className="stack-gap" style={{ marginTop: 10 }}>
                  {(doc.products || []).length > 8 ? (
                    <input
                      value={productQ}
                      onChange={(e) => setProductQ(e.target.value)}
                      placeholder="Buscar producto o código"
                      aria-label="Buscar productos"
                    />
                  ) : null}
                  {q && products.length === 0 ? (
                    <p className="muted" role="status">Sin coincidencias. Borra la búsqueda para ver todo el pedido.</p>
                  ) : null}
                  {products.map((p, idx) => {
                    const units = typeof p.unidades === "number" ? p.unidades : 0
                    const box = breakdownBoxUnits(units, p.units_per_box ?? null)
                    return (
                      <div
                        key={`${key}-p-${p.source_detail_id ?? idx}`}
                        className="card guide-product-card"
                      >
                        <div className="muted" style={{ fontSize: "0.72rem" }}>
                          {productCategoryLabel(p) || "Producto"}
                          {productBarcodeLabel(p)
                            ? ` · ${productBarcodeLabel(p)}`
                            : ""}
                        </div>
                        <div className="product-name">{commercialProductLabel(p)}</div>
                        <div className="guide-product-qty">
                          <span className="pill pill-ok">
                            {units} u
                          </span>
                          {box.pillLabel ? (
                            <span className="pill">{box.pillLabel}</span>
                          ) : null}
                          {p.units_per_box ? (
                            <span className="pill">x{p.units_per_box}/caja</span>
                          ) : null}
                        </div>
                      </div>
                    )
                  })}
                </div>
              ) : null}
            </div>
          )
        })}
      </div>
    </DeliveryStepChrome>
  )
}
