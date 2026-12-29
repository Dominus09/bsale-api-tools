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
} from "@/lib/delivery-flow"
import {
  commercialProductLabel,
  productBarcodeLabel,
  productCategoryLabel,
} from "@/lib/delivery-labels"
import { breakdownBoxUnits } from "@/lib/box-units"
import { useDeliveryParams } from "@/lib/use-delivery-params"
import { useVisitSession } from "@/lib/use-visit-session"

type Mode = "simple" | "detailed"

export default function EntregaDocumentosPage() {
  const { planId, customerKey } = useDeliveryParams()
  const router = useRouter()
  const session = useVisitSession(planId, customerKey)
  const fichaHref = buildEntregaHref(planId, customerKey, "ficha")
  const [gateErr, setGateErr] = useState<string | null>(null)
  const [mode, setMode] = useState<Mode>("simple")
  const [busyKey, setBusyKey] = useState<string | null>(null)
  const saving = useRef(false)
  const [reloadRequired, setReloadRequired] = useState(false)
  const [savedVersion, setSavedVersion] = useState<number | null>(null)
  const [partialKey, setPartialKey] = useState<string | null>(null)
  const [partialNote, setPartialNote] = useState("")
  /** Productos con diferencia: cantidad REAL entregada (no forzar 0). */
  const [diffDelivered, setDiffDelivered] = useState<Record<number, string>>({})
  const [productQ, setProductQ] = useState("")
  const [expandedKey, setExpandedKey] = useState<string | null>(null)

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

  const needsRefresh = reloadRequired || !session.visitDetail ||
    (savedVersion !== null && (visitVersion ?? 0) < savedVersion)
  const busy = busyKey !== null

  async function saveDocument(
    doc: DriverDocument,
    result: Pick<Parameters<typeof confirmVisitDocumentDelivery>[2],
      "mode" | "notes" | "difference_lines" | "rest_delivered_confirmed">,
  ) {
    if (saving.current || busy || !documentsReady || needsRefresh ||
        !session.activeVisit || !doc.related_document_id) return
    saving.current = true
    setBusyKey(docKeyFromDocument(doc))
    setGateErr(null)
    try {
      const saved = await confirmVisitDocumentDelivery(planId, session.activeVisit.id, {
        related_document_id: doc.related_document_id,
        oc_document_id: doc.oc_document_id ?? null,
        document_number: doc.document_number ?? null,
        document_type: doc.document_type ?? null,
        document_total: doc.document_total ?? null,
        expected_version: visitVersion ?? null,
        ...result,
      })
      if (typeof saved.visit_version === "number") setSavedVersion(saved.visit_version)
      setPartialKey(null)
      setDiffDelivered({})
      setPartialNote("")
      setProductQ("")
      setExpandedKey("")
      // El siguiente folio necesita la versión actualizada de la misma visita.
      await session.softReloadVisitDetail()
    } catch (e) {
      if (!(e instanceof ApiError) || e.status === 409 || e.status >= 500) {
        setReloadRequired(true)
      } else {
        setGateErr(e.message)
      }
    } finally {
      setBusyKey(null)
      saving.current = false
    }
  }

  async function confirmFull(doc: DriverDocument) {
    if (saving.current || busy) return
    if (!window.confirm(
      `¿Confirma entrega COMPLETA de ${doc.document_type || "Doc"} ${doc.document_number}?\nSe registrarán todas las cantidades del pedido.`,
    )) return
    await saveDocument(doc, { mode: "full", notes: "Confirmación masiva modo simple" })
  }

  async function confirmPartial(doc: DriverDocument) {
    if (saving.current || busy) return
    const selected = (doc.products || []).filter(
      (p) => p.source_detail_id != null && diffDelivered[Number(p.source_detail_id)] != null,
    )
    if (!selected.length) {
      setGateErr("Seleccione al menos un producto con diferencia")
      return
    }
    const diffs: Array<{
      source_detail_id: number
      delivered_units: number
      undelivered_reason: string
      undelivered_note: string
    }> = []
    for (const p of selected) {
      const sid = Number(p.source_detail_id)
      const planned = typeof p.unidades === "number" ? p.unidades : 0
      const raw = String(diffDelivered[sid] ?? "").trim()
      if (raw === "") {
        setGateErr(
          `Indique unidades entregadas de «${commercialProductLabel(p)}» (menos de ${planned}). Si desconoce la cantidad, use Incidencia.`,
        )
        return
      }
      const delivered = Number(raw.replace(",", "."))
      if (!Number.isFinite(delivered) || delivered < 0 || delivered > planned) {
        setGateErr(
          `Cantidad inválida en «${commercialProductLabel(p)}» (0…${planned})`,
        )
        return
      }
      if (delivered >= planned) {
        setGateErr(
          `«${commercialProductLabel(p)}» sin diferencia real: quítelo de la lista o use entrega completa`,
        )
        return
      }
      diffs.push({
        source_detail_id: sid,
        delivered_units: delivered,
        undelivered_reason: "physical_shortage",
        undelivered_note: partialNote.trim() || "Diferencia en modo simple",
      })
    }
    const summary = diffs
      .map((d) => {
        const p = selected.find((x) => Number(x.source_detail_id) === d.source_detail_id)
        const planned = typeof p?.unidades === "number" ? p.unidades : "?"
        return `${commercialProductLabel(p || {})}: ${d.delivered_units}/${planned}`
      })
      .join("\n")
    if (
      !window.confirm(
        `¿Registrar entrega PARCIAL de ${doc.document_type || "Doc"} ${doc.document_number}?\n${summary}\n\nEl resto se registrará como entregado completo.`,
      )
    ) {
      return
    }
    await saveDocument(doc, {
      mode: "partial",
      difference_lines: diffs,
      rest_delivered_confirmed: true,
      notes: partialNote.trim() || null,
    })
  }

  async function confirmNone(doc: DriverDocument) {
    if (saving.current || busy) return
    if (!window.confirm(
      `¿Marcar ${doc.document_type || "Doc"} ${doc.document_number} como NO ENTREGADO?\nPara rechazo con foto usa Incidencia.`,
    )) return
    await saveDocument(doc, { mode: "none", notes: "No entregado (modo simple)" })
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

  if (!documentsReady || (!busy && needsRefresh)) {
    return (
      <div className="stack-gap">
        <div className="banner banner-info" role="status">
          {!documentsReady
            ? "Solo consulta. Faltan facturas o productos por verificar. Pide a despacho que revise los documentos."
            : "No pudimos verificar el último registro. Actualiza antes de volver a confirmar."}
        </div>
        <button
          type="button"
          className="btn btn-primary"
          onClick={() => {
            setPartialKey(null)
            setPartialNote("")
            setDiffDelivered({})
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
                  ? (nextDoc ? `Confirma el folio ${nextDoc.document_number} para continuar` : "Documento confirmado")
                  : `${doneCount} de ${perDoc.length} confirmados${nextDoc ? " · Falta folio " + nextDoc.document_number : ""}`}
          </div>
          {gateErr ? <div className="banner banner-error" role="alert">{gateErr}</div> : null}
          <div className="btn-row">
            <button
              type="button"
              className="btn btn-ghost"
              disabled={busy}
              onClick={() => router.push(buildEntregaHref(planId, customerKey, "incidencia"))}
            >
              Incidencia
            </button>
            <button
              type="button"
              className="btn btn-primary"
              disabled={busy || !canPay}
              onClick={() => router.push(buildEntregaHref(planId, customerKey, "cobranza"))}
            >
              Continuar a forma de pago
            </button>
          </div>
        </>
      }
    >
      <div className="filter-chips" role="group" aria-label="Modo de captura">
        <button
          type="button"
          className={`filter-chip${mode === "simple" ? " active" : ""}`}
          disabled={busy || partialKey !== null}
          onClick={() => setMode("simple")}
        >
          Guía rápida
        </button>
        <button
          type="button"
          className={`filter-chip${mode === "detailed" ? " active" : ""}`}
          disabled={busy || partialKey !== null}
          onClick={() => setMode("detailed")}
        >
          Modo detallado
        </button>
      </div>

      {mode === "simple" ? (
        <p className="muted" style={{ margin: 0, fontSize: "0.82rem" }}>
          Revisa cada folio. Si entregaste todo, elige «Entrega completa».
          Si faltaron productos, elige «Entrega parcial».
        </p>
      ) : (
        <p className="muted" style={{ margin: 0, fontSize: "0.82rem" }}>
          Abre el documento para registrar cantidades y motivos por producto.
        </p>
      )}

      <div className="stack-gap">
        {perDoc.map(({ doc, prog }, index) => {
          const key = docKeyFromDocument(doc)
          const href = buildEntregaHref(planId, customerKey, "documentos", {
            docKey: key,
          })
          const expanded = expandedKey === key || (expandedKey === null && perDoc.length === 1)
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
                  {doc.document_type || "Documento"} {doc.document_number ?? "—"}
                </h3>
                <span className={`pill${prog.ok ? " pill-ok" : ""}`}>{prog.label}</span>
              </div>
              <div className="muted" style={{ fontSize: "0.85rem", marginTop: 6 }}>
                {moneyCLP(doc.document_total)} · {(doc.products || []).length} producto(s)
              </div>

              {mode === "simple" && prog.registrable ? (
                <>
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

                  {!prog.complete && partialKey === null ? (
                    <div className="doc-result-actions">
                      <button
                        type="button"
                        className="btn btn-primary"
                        disabled={busy}
                        onClick={() => void confirmFull(doc)}
                      >
                        {busyKey === key ? "Guardando…" : "Entrega completa"}
                      </button>
                      <button
                        type="button"
                        className="btn btn-secondary"
                        disabled={busy}
                        onClick={() => {
                          setPartialKey(key)
                          setDiffDelivered({})
                          setGateErr(null)
                          setPartialNote("")
                        }}
                      >
                        Entrega parcial
                      </button>
                      <button
                        type="button"
                        className="btn btn-ghost"
                        disabled={busy}
                        onClick={() => void confirmNone(doc)}
                      >
                        No entregado
                      </button>
                      {!busy ? (
                        <Link href={href} className="btn btn-ghost btn-compact">
                          Abrir modo detallado
                        </Link>
                      ) : null}
                    </div>
                  ) : null}

                  {partialKey === key ? (
                    <div className="card" style={{ marginTop: 10 }}>
                      <strong>Entrega parcial · Folio {doc.document_number}</strong>
                      <p style={{ marginTop: 6, fontSize: "0.85rem" }}>
                        Marca solo los faltantes físicos e indica cuántas unidades
                        entregaste. El resto se registra completo. Si el cliente
                        rechazó productos, cancela y usa «Modo detallado».
                      </p>
                      <div className="stack-gap">
                        {(doc.products || [])
                          .filter((p) => p.source_detail_id != null)
                          .map((p) => {
                            const sid = Number(p.source_detail_id)
                            const planned =
                              typeof p.unidades === "number" ? p.unidades : 0
                            const selected = diffDelivered[sid] != null
                            return (
                              <div
                                key={`diff-${sid}`}
                                className="card guide-product-card"
                                style={{
                                  borderColor: selected
                                    ? "var(--accent)"
                                    : undefined,
                                }}
                              >
                                <label
                                  style={{
                                    display: "flex",
                                    gap: 8,
                                    alignItems: "flex-start",
                                    fontSize: "0.85rem",
                                  }}
                                >
                                  <input
                                    type="checkbox"
                                    disabled={busy}
                                    checked={selected}
                                    onChange={(e) => {
                                      setDiffDelivered((prev) => {
                                        const next = { ...prev }
                                        if (e.target.checked) {
                                          next[sid] = ""
                                        } else {
                                          delete next[sid]
                                        }
                                        return next
                                      })
                                    }}
                                  />
                                  <span>
                                    {commercialProductLabel(p)}
                                    <span className="muted">
                                      {" "}
                                      · pedido {planned} u
                                    </span>
                                  </span>
                                </label>
                                {selected ? (
                                  <div
                                    className="field"
                                    style={{ marginTop: 8, marginBottom: 0 }}
                                  >
                                    <label htmlFor={`deliv-${key}-${sid}`}>
                                      Unidades entregadas (menos de {planned})
                                    </label>
                                    <input
                                      id={`deliv-${key}-${sid}`}
                                      disabled={busy}
                                      inputMode="decimal"
                                      value={diffDelivered[sid] ?? ""}
                                      placeholder="Ej. 35"
                                      onChange={(e) =>
                                        setDiffDelivered((prev) => ({
                                          ...prev,
                                          [sid]: e.target.value,
                                        }))
                                      }
                                    />
                                    <button
                                      type="button"
                                      className="btn btn-ghost btn-compact"
                                      disabled={busy}
                                      style={{ marginTop: 6 }}
                                      onClick={() =>
                                        setDiffDelivered((prev) => ({
                                          ...prev,
                                          [sid]: "0",
                                        }))
                                      }
                                    >
                                      Nada entregado (0)
                                    </button>
                                  </div>
                                ) : null}
                              </div>
                            )
                          })}
                      </div>
                      <div className="field" style={{ marginTop: 10 }}>
                        <label htmlFor={`partial-note-${key}`}>Motivo / nota</label>
                        <input
                          id={`partial-note-${key}`}
                          disabled={busy}
                          value={partialNote}
                          onChange={(e) => setPartialNote(e.target.value)}
                          placeholder="Ej. faltaron dos cajas"
                        />
                      </div>
                      <p className="muted" style={{ fontSize: "0.78rem" }}>
                        Si desconoces la cantidad, elige «Incidencia».
                      </p>
                      <div className="btn-row" style={{ marginTop: 10 }}>
                        <button
                          type="button"
                          className="btn btn-ghost"
                          disabled={busy}
                          onClick={() => {
                            setGateErr(null)
                            setPartialNote("")
                            setPartialKey(null)
                            setDiffDelivered({})
                          }}
                        >
                          Cancelar
                        </button>
                        <button
                          type="button"
                          className="btn btn-primary"
                          disabled={busy}
                          onClick={() => void confirmPartial(doc)}
                        >
                          {busy ? "Guardando…" : "Confirmar parcial"}
                        </button>
                      </div>
                    </div>
                  ) : null}
                </>
              ) : null}

              {mode === "detailed" && prog.registrable ? (
                <div className="doc-card-actions">
                  <div className="line-progress" role="status">
                    Registrados {prog.registered} de {prog.expected} · Pendientes{" "}
                    {prog.pending}
                  </div>
                  <Link href={href} className="btn btn-secondary btn-block">
                    Abrir documento
                  </Link>
                </div>
              ) : null}

              {!prog.registrable ? (
                <p className="muted" style={{ fontSize: "0.82rem", marginTop: 8 }} role="status">
                  Sin detalle confiable: solo lectura. No se registra entrega
                  verificada de este documento.
                </p>
              ) : null}
            </div>
          )
        })}
      </div>
    </DeliveryStepChrome>
  )
}
