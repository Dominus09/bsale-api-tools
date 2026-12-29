"use client"

import { useParams } from "next/navigation"
import { useEffect, useState } from "react"
import { AppLink } from "@/components/app-link"
import { ApiError, getMyCliente } from "@/lib/api"
import { getSessionUserId } from "@/lib/auth"
import { breakdownBoxUnits } from "@/lib/box-units"
import { formatRutDisplay } from "@/lib/format-rut"
import { deliveryDocumentsReady, moneyCLP, salesDocumentLabel } from "@/lib/delivery-flow"
import {
  commercialProductLabel,
  productBarcodeLabel,
  productCategoryLabel,
} from "@/lib/delivery-labels"
import { isDeviceOffline, readOfflineClientDetail } from "@/lib/offline-load"
import { isLikelyOfflineError, saveOfflineClientDetail } from "@/lib/offline-store"
import {
  refreshOfflineV2PilotAuthorization,
  resolveOfflineV2UiEnabledForPlan,
} from "@/lib/offline-v2-pilot-auth"
import { resolveSemaphore, validationLabelEs } from "@/lib/semaphore"
import { DeliveryLocalToolsHost } from "@/components/delivery-local-tools-host"
import styles from "../locate.module.css"
import { callablePhone, destinationLink, stopNames, localLabel } from "@/lib/driver-route"
import { useRouteRecords } from "@/lib/use-route-records"
import { OfflineOutboxPanel } from "@/components/offline-outbox-panel"
import { DeliveryVisitStart } from "@/components/delivery-visit-start"
import { clientSalesSummary, driverObservations } from "@/lib/clients-list-safe"

export default function ClienteFichaPage() {
  const params = useParams()
  const planId = Number(params.planId)
  const rawKey = params.customerKey
  const customerKey = decodeURIComponent(
    Array.isArray(rawKey) ? rawKey.join("/") : String(rawKey || ""),
  )
  const [data, setData] = useState<Awaited<ReturnType<typeof getMyCliente>> | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [reloadToken, setReloadToken] = useState(0)
  const [lightbox, setLightbox] = useState<string | null>(null)
  const [showPedido, setShowPedido] = useState(false)
  const [offlineSource, setOfflineSource] = useState<string | null>(null)
  const { local, revision } = useRouteRecords(planId, offlineSource)
  const localOp = local.get(customerKey)
  const [outboxOpen, setOutboxOpen] = useState(false)
  const [offlineV2Ui, setOfflineV2Ui] = useState(false)

  useEffect(() => {
    let cancelled = false
    async function loadPilot() {
      if (!Number.isFinite(planId) || planId < 1) {
        setOfflineV2Ui(false)
        return
      }
      // IDB grant primero (modo avión); red solo en background si hay conexión.
      const localOk = await resolveOfflineV2UiEnabledForPlan(planId)
      if (!cancelled) setOfflineV2Ui(localOk)
      if (isDeviceOffline()) return
      void refreshOfflineV2PilotAuthorization(planId).then(async () => {
        if (cancelled) return
        setOfflineV2Ui(await resolveOfflineV2UiEnabledForPlan(planId))
      })
    }
    void loadPilot()
    function onPilot() {
      void resolveOfflineV2UiEnabledForPlan(planId).then((ok) => {
        if (!cancelled) setOfflineV2Ui(ok)
      })
    }
    window.addEventListener("lq-offline-v2-pilot-changed", onPilot)
    return () => {
      cancelled = true
      window.removeEventListener("lq-offline-v2-pilot-changed", onPilot)
    }
  }, [planId])

  useEffect(() => {
    if (!Number.isFinite(planId) || planId < 1 || !customerKey) {
      setError("Cliente inválido")
      return
    }
    let cancelled = false
    const uid = getSessionUserId()
    const current = () => !cancelled && uid === getSessionUserId()
    async function loadFromOffline() {
      const outcome = await readOfflineClientDetail(planId, customerKey)
      if (!current()) return
      if (outcome.status === "success") {
        setData(outcome.payload as Awaited<ReturnType<typeof getMyCliente>>)
        setOfflineSource(outcome.syncedAt)
        setError(null)
        return
      }
      setError(outcome.message)
    }
    async function load() {
      const local = await readOfflineClientDetail(planId, customerKey)
      let hasLocal = false
      if (current() && local.status === "success") {
        setData(local.payload as Awaited<ReturnType<typeof getMyCliente>>)
        setOfflineSource(local.syncedAt)
        setError(null)
        hasLocal = true
      } else if (current() && isDeviceOffline()) {
        setError(
          local.status === "error" || local.status === "empty"
            ? local.message
            : "Esta ficha no está descargada.",
        )
        return
      }
      // Con snapshot local: no esperar API (avión con navigator.onLine=true).
      if (!current() || isDeviceOffline()) return
      if (hasLocal) {
        void getMyCliente(planId, customerKey)
          .then(async (res) => {
            if (!current()) return
            setData(res)
            setError(null)
            setOfflineSource(null)
            if (uid) {
              await saveOfflineClientDetail(uid, planId, customerKey, {
                payload: res,
                syncedAt: new Date().toISOString(),
              })
            }
          })
          .catch((err) => {
            if (current() && err instanceof ApiError && [401, 403, 404].includes(err.status)) {
              setData(null)
              setOfflineSource(null)
              setError("Cliente no pertenece a tu despacho o no estás autorizado.")
            }
          })
        return
      }
      try {
        const res = await getMyCliente(planId, customerKey)
        if (!current()) return
        setData(res)
        setError(null)
        setOfflineSource(null)
        if (uid) {
          await saveOfflineClientDetail(uid, planId, customerKey, {
            payload: res,
            syncedAt: new Date().toISOString(),
          })
        }
      } catch (err) {
        if (!current() || hasLocal) return
        if (isLikelyOfflineError(err) || isDeviceOffline()) {
          await loadFromOffline()
          return
        }
        if (err instanceof ApiError && (err.status === 404 || err.status === 403)) {
          setError("Cliente no pertenece a tu despacho o no estás autorizado.")
        } else {
          setError(err instanceof ApiError ? err.message : "Error al cargar ficha")
        }
      }
    }
    void load()
    return () => {
      cancelled = true
    }
  }, [planId, customerKey, reloadToken, revision])

  if (error) {
    return (
      <div className="stack-gap">
        <AppLink href={`/despachos/${planId}/clientes`} className="muted">
          ← Clientes
        </AppLink>
        <div className="banner banner-error">{error}</div>
      </div>
    )
  }

  if (!data) {
    return <div className="empty">Cargando ficha…</div>
  }

  // Solo la presentación filtra documentos. El inicio valida el conjunto original completo.
  const documents = data.documents ?? []
  const expected = data.document_count ?? documents.length
  const hasDocuments = deliveryDocumentsReady(documents, expected)
  const { sales, amount } = clientSalesSummary(documents, expected)
  const c = data.client
  const phone = callablePhone(c.phone)
  const nav = data.navigation
  const facadeUrl = c.facade?.url || c.facade_photo || null
  const rut = formatRutDisplay(c.rut)
  const destination = destinationLink(c)
  const { title, subtitle } = stopNames(c)
  const gpsOk = destination?.gps === true
  const visit = data.active_visit
  const closed = data.last_closed_visit
  const adminReview = Boolean(data.capabilities?.admin_review_pending)
  const operationalStatus = adminReview
    ? closed?.status
    : visit?.status === "in_progress"
      ? "in_progress"
      : closed?.status || data.latest_visit?.status || visit?.status
  const sem = resolveSemaphore({
    status: operationalStatus,
    resultReason: closed?.result_reason || visit?.result_reason,
  })
  const operationalLabel = adminReview
    ? `${sem.labelEs} · revisión admin`
    : visit?.status === "in_progress" && !adminReview
      ? "En atención"
      : !visit && !closed
        ? "Pendiente"
        : sem.labelEs
  const valLabel = validationLabelEs(closed?.closure_review_status)
  const obs = driverObservations(c.observations)
  const backClients = `/despachos/${planId}/clientes`
  const loadGroup =
    (c.load_groups || [])[0]?.name ||
    ((c.load_groups || [])[0]?.load_batch_id
      ? `Grupo ${(c.load_groups || [])[0]?.load_batch_id}`
      : null)

  return (
    <div className="stack-gap">
      <AppLink href={backClients} className="muted" style={{ fontSize: "0.85rem" }}>
        ← Clientes
      </AppLink>

      <div className="card driver-ficha-card">
        <div className="ficha-head">
          <button
            type="button"
            className="facade-thumb"
            onClick={() => facadeUrl && setLightbox(facadeUrl)}
            aria-label={facadeUrl ? "Ampliar fachada" : "Local"}
            disabled={!facadeUrl}
          >
            {facadeUrl ? (
              // eslint-disable-next-line @next/next/no-img-element
              <img src={facadeUrl} alt="" />
            ) : (
              <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" aria-hidden>
                <path d="M4 10.5 12 4l8 6.5V20a1 1 0 0 1-1 1h-5v-6H10v6H5a1 1 0 0 1-1-1v-9.5Z" />
              </svg>
            )}
          </button>
          <div className="ficha-head-main">
            <h2 className="client-card-name" style={{ fontSize: "1.15rem" }}>
              {title}
            </h2>
            {subtitle ? (
              <p className="muted" style={{ margin: "2px 0 8px", fontSize: "0.82rem" }}>
                {subtitle}
              </p>
            ) : null}
            <div className="ficha-summary" style={{ marginTop: 0 }}>
              {rut && <span className="pill">RUT {rut}</span>}
              <span className={`pill${gpsOk ? " pill-ok" : ""}`}>
                {gpsOk ? "GPS disponible" : "Sin GPS"}
              </span>
            </div>
          </div>
        </div>

        {obs ? <div className="obs-block driver-ficha-obs"><strong>Observaciones de entrega</strong><div>{obs}</div></div> : null}

        <p className={styles.address}>{[c.address, c.city].filter(Boolean).join(", ") || "Sin dirección"}</p>
        {!gpsOk && <p className={styles.caution}>{destination
          ? "Sin GPS. La búsqueda es aproximada. Confirma la dirección antes de ir."
          : phone ? "Llama para confirmar la ubicación." : "Confirma la ubicación con despacho."}</p>}
        {(destination || phone) && <div className={styles.actions}>
          {destination && <a className={styles.maps} href={destination.href} target="_blank" rel="noopener noreferrer">
            {destination.label}
          </a>}
          {phone && <a className={styles.call} href={`tel:${phone}`}>
            Llamar <small>{phone}</small>
          </a>}
        </div>}
        {!phone && <p className="driver-small-note">Sin teléfono válido</p>}

        <section className="kpi" aria-label="Boletas y facturas" style={{ marginTop: 12 }}>
          {sales.length === 0 ? (
            <span className="muted">Boleta o factura por confirmar</span>
          ) : (
            <>
              {sales.map(({ doc, amount: value }) => (
                <div key={doc.related_document_id} className="meta-row">
                  <span>{salesDocumentLabel(doc)}</span>
                  <strong>{value == null ? "Monto por verificar" : moneyCLP(value)}</strong>
                </div>
              ))}
              {amount == null ? (
                <p className={styles.caution}>Faltan datos. Confirma el total con despacho.</p>
              ) : sales.length > 1 ? (
                <div className="meta-row" style={{ borderTop: "1px solid var(--border)", paddingTop: 8, marginTop: 8 }}>
                  <strong>Total documentos</strong><strong>{moneyCLP(amount)}</strong>
                </div>
              ) : null}
              <p className={styles.legal}>Antes de cobrar, verifica el saldo de cada folio.</p>
            </>
          )}
        </section>

        <div className="group-row" style={{ marginTop: 10 }}>
          {localOp ? <span className={localOp.server_confirmed ? "pill pill-ok" : "pill pill-warn"}>
            {localLabel(localOp)}
          </span> : <span className={`sem-pill ${sem.cssClass}`}>{operationalLabel}</span>}
          {loadGroup && <span className="pill">{loadGroup}</span>}
          {valLabel ? (
            <span
              className={`pill${
                closed?.closure_review_status === "pending_review" ? " pill-warn" : ""
              }`}
            >
              {valLabel}
            </span>
          ) : null}
        </div>
      </div>

      {nav?.warning_es ? (
        <div className="banner banner-info" style={{ fontSize: "0.82rem" }}>
          {nav.warning_es}
        </div>
      ) : null}

      {sales.length > 0 && <div className="btn-row">
        <button
          type="button"
          className="btn btn-secondary"
          aria-expanded={showPedido}
          onClick={() => setShowPedido((v) => !v)}
        >
          {showPedido ? "Ocultar pedido" : "Ver pedido"}
        </button>
      </div>}

      {showPedido && sales.length > 0 ? (
        <div className="stack-gap">
          <p className="muted" style={{ margin: 0, fontSize: "0.8rem" }}>
            Guía de entrega (solo consulta). No inicia visita ni registra
            cantidades.
          </p>
          {sales.map(({ doc, amount: value }) => (
            <div key={doc.related_document_id} className="card">
              <h3 style={{ margin: 0, fontSize: "0.95rem" }}>
                {salesDocumentLabel(doc)}
              </h3>
              <p className="muted" style={{ margin: "4px 0 8px", fontSize: "0.8rem" }}>
                {value == null ? "Monto por verificar" : moneyCLP(value)} · {doc.products?.length ? `${doc.products.length} producto(s)` : "Detalle por confirmar"}
              </p>
              <div className="stack-gap">
                {(doc.products || []).map((p, pi) => {
                  const units = typeof p.unidades === "number" ? p.unidades : 0
                  const box = breakdownBoxUnits(units, p.units_per_box ?? null, {
                    sinUnidadCaja: p.sin_unidad_caja,
                    equivalenceStatus: p.equivalence_status,
                  })
                  return (
                    <div
                      key={`pp-${p.source_detail_id ?? pi}`}
                      className="card guide-product-card"
                    >
                      <div className="muted" style={{ fontSize: "0.72rem" }}>
                        {productCategoryLabel(p) || "Producto"}
                        {productBarcodeLabel(p) ? ` · ${productBarcodeLabel(p)}` : ""}
                      </div>
                      <div className="product-name">{commercialProductLabel(p)}</div>
                      <div className="guide-product-qty">
                        <span className="pill pill-ok">{units} u</span>
                        {box.pillLabel ? <span className="pill">{box.pillLabel}</span> : null}
                        {p.units_per_box ? (
                          <span className="pill">x{p.units_per_box}/caja</span>
                        ) : null}
                      </div>
                    </div>
                  )
                })}
              </div>
            </div>
          ))}
        </div>
      ) : null}

      {localOp ? (
        <div className="stack-gap">
          <div className="banner banner-info">
            {localOp.server_confirmed ? "El servidor ya confirmó este registro."
              : "Hay un registro en este teléfono. Revisa su envío antes de volver a atender al cliente."}
          </div>
          <button className="btn btn-secondary" type="button" onClick={() => setOutboxOpen(true)}>
            Revisar mis envíos
          </button>
          <AppLink className="btn btn-primary" href={backClients}>Seguir recorrido</AppLink>
          <OfflineOutboxPanel open={outboxOpen} onClose={() => setOutboxOpen(false)} />
        </div>
      ) : (
        <>
          <DeliveryVisitStart
            planId={planId}
            customerKey={customerKey}
            clientName={c.client_name || "Cliente"}
            documentCount={expected}
            documents={documents}
            documentTotalLabel={amount != null ? moneyCLP(amount) : "—"}
            p4Ready={Boolean(data.p4?.tables_ready)}
            p4Note={data.p4?.note_es}
            activeVisit={data.active_visit || null}
            latestVisit={data.latest_visit || data.active_visit || null}
            lastClosedVisit={data.last_closed_visit || null}
            allowCreateAfterClose={
              data.capabilities?.create_new_visit_after_close ??
              !["completed", "partial", "not_delivered"].includes(
                String(data.last_closed_visit?.status || ""),
              )
            }
            blockNote={data.capabilities?.note_es || null}
            offlineReadOnly={Boolean(offlineSource)}
            onChanged={() => setReloadToken((n) => n + 1)}
          />

          {!offlineSource &&
          !adminReview &&
          (data.active_visit?.status === "in_progress" ||
            (hasDocuments && (data.capabilities?.start_delivery_visit ||
              data.capabilities?.create_new_visit_after_close))) ? (
            <details className="card">
              <summary style={{ cursor: "pointer", padding: "12px 0", fontWeight: 650 }}>No pude entregar</summary>
              <div className="btn-row">
                <AppLink
                  href={`/despachos/${planId}/clientes/${encodeURIComponent(customerKey)}/entrega/incidencia?reason=closed_store`}
                  className="btn btn-danger"
                  style={{ textAlign: "center" }}
                >
                  Local cerrado
                </AppLink>
                <AppLink
                  href={`/despachos/${planId}/clientes/${encodeURIComponent(customerKey)}/entrega/incidencia?reason=rejected_order`}
                  className="btn btn-secondary"
                  style={{ textAlign: "center" }}
                >
                  Pedido rechazado
                </AppLink>
              </div>
            </details>
          ) : null}

          {offlineSource && !hasDocuments ? (
            <p className="banner banner-info">
              Esta copia no tiene el pedido completo. Confirma la carga con bodega y actualiza el despacho con conexión.
            </p>
          ) : offlineSource && offlineV2Ui ? (
            <div className="stack-gap">
              <div className="banner banner-info">
                <strong>Entrega sin conexión</strong>
                <div style={{ fontSize: "0.78rem", marginTop: 4 }}>
                  Si entregaste solo una parte, llama a tu encargado y espera a tener señal para marcar «Entrega parcial».
                </div>
              </div>
              <div className="btn-row">
                <AppLink
                  href={`/despachos/${planId}/clientes/${encodeURIComponent(customerKey)}/entrega/offline-completa`}
                  className="btn btn-primary"
                  style={{ textAlign: "center" }}
                >
                  Entrega completa (local)
                </AppLink>
                <AppLink
                  href={`/despachos/${planId}/clientes/${encodeURIComponent(customerKey)}/entrega/offline-cerrado`}
                  className="btn btn-danger"
                  style={{ textAlign: "center" }}
                >
                  Local cerrado (local)
                </AppLink>
              </div>
              <p className="muted" style={{ margin: 0, fontSize: "0.78rem" }}>
                Lo guardado queda en el teléfono hasta que el servidor lo confirme. Después podrás compartir el reporte.
              </p>
            </div>
          ) : offlineSource ? (
            <div className="banner banner-info">
              <strong>Consulta sin conexión</strong>
              <div style={{ fontSize: "0.78rem", marginTop: 4 }}>
                Puedes consultar esta ficha. Para guardar entregas sin conexión, prepara y autoriza el despacho mientras tengas internet.
              </div>
            </div>
          ) : (
            <DeliveryLocalToolsHost
              planId={planId}
              customerKey={customerKey}
              address={c.address}
              city={c.city}
              latitude={c.latitude}
              longitude={c.longitude}
              coordinatesSource={c.coordinates_source}
              locationRegistration={c.location_registration}
              facade={c.facade}
              facadePhoto={c.facade_photo}
              navigationUrl={destination?.gps ? destination.href : null}
              warnAccuracyM={data.p3?.gps_warn_accuracy_m}
              backHref={backClients}
              onChanged={() => setReloadToken((n) => n + 1)}
            />
          )}
        </>
      )}

      {lightbox ? (
        <div className="lightbox" role="dialog" aria-modal="true">
          <button
            type="button"
            className="drawer-backdrop"
            aria-label="Cerrar imagen"
            onClick={() => setLightbox(null)}
          />
          {/* eslint-disable-next-line @next/next/no-img-element */}
          <img src={lightbox} alt="Fachada ampliada" />
        </div>
      ) : null}
    </div>
  )
}
