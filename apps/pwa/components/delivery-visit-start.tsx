"use client"

import { useRouter } from "next/navigation"
import { useMemo, useRef, useState } from "react"
import {
  ApiError,
  type DeliveryVisit,
  type DriverDocument,
  startDeliveryVisit,
} from "@/lib/api"
import { buildEntregaHref, deliveryDocumentsReady, visitStatusLabel } from "@/lib/delivery-flow"
import { resultadoHref } from "@/lib/finalize-visit-nav"
import { resolveVisitRecovery } from "@/lib/visit-recovery"

type Props = {
  planId: number
  customerKey: string
  clientName: string
  documents: DriverDocument[]
  documentCount: number
  documentTotalLabel: string
  p4Ready: boolean
  p4Note?: string | null
  activeVisit: DeliveryVisit | null
  latestVisit?: DeliveryVisit | null
  lastClosedVisit?: DeliveryVisit | null
  /** Si false, no ofrecer "nueva visita" tras cierre válido. */
  allowCreateAfterClose?: boolean
  blockNote?: string | null
  /** Solo lectura offline: no iniciar / retomar escritura en servidor. */
  offlineReadOnly?: boolean
  onChanged: () => void
}

function captureGps(): Promise<{
  lat: number
  lng: number
  accuracy: number | null
  at: string
} | null> {
  return new Promise((resolve) => {
    if (!navigator.geolocation) {
      resolve(null)
      return
    }
    navigator.geolocation.getCurrentPosition(
      (pos) => {
        resolve({
          lat: pos.coords.latitude,
          lng: pos.coords.longitude,
          accuracy:
            typeof pos.coords.accuracy === "number" ? pos.coords.accuracy : null,
          at: new Date(pos.timestamp || Date.now()).toISOString(),
        })
      },
      () => resolve(null),
      { enableHighAccuracy: true, timeout: 20000, maximumAge: 0 },
    )
  })
}

/** Ficha: estado + Retomar / Ver resultado histórico / Nueva visita explícita. */
export function DeliveryVisitStart(props: Props) {
  const router = useRouter()
  const startLock = useRef(false)
  const documentsReady = deliveryDocumentsReady(props.documents, props.documentCount)
  const [busy, setBusy] = useState(false)
  const [err, setErr] = useState<string | null>(null)
  const [confirmNewAfterClosed, setConfirmNewAfterClosed] = useState(false)

  const recovery = useMemo(
    () =>
      resolveVisitRecovery({
        activeVisit: props.activeVisit,
        latestVisit: props.latestVisit,
        lastClosedVisit: props.lastClosedVisit,
      }),
    [props.activeVisit, props.latestVisit, props.lastClosedVisit],
  )

  const canResume = recovery.canResumeActive
  const closedWithAdminDup = recovery.adminReviewPending
  const closedOnly =
    !canResume && !closedWithAdminDup && recovery.canViewClosedResult

  const canWrite = documentsReady && props.p4Ready && !props.offlineReadOnly

  async function onStart() {
    if (startLock.current || !documentsReady || !props.p4Ready) return
    if (props.offlineReadOnly || (typeof navigator !== "undefined" && !navigator.onLine)) {
      setErr(
        "Sin conexión. Espera a tener señal para iniciar la entrega en línea.",
      )
      return
    }
    startLock.current = true
    setBusy(true)
    setErr(null)
    try {
      const gps = await captureGps()
      const idem =
        typeof crypto !== "undefined" && "randomUUID" in crypto
          ? crypto.randomUUID()
          : `start-${Date.now()}`
      const body = gps
        ? {
            latitude: gps.lat,
            longitude: gps.lng,
            accuracy_m: gps.accuracy,
            gps_captured_at: gps.at,
            gps_source: "device",
            idempotency_key: idem,
          }
        : {
            gps_exception_code: "gps_unavailable",
            gps_exception_note:
              "GPS no disponible o permiso denegado en el dispositivo",
            idempotency_key: idem,
          }
      await startDeliveryVisit(props.planId, props.customerKey, body)
      setConfirmNewAfterClosed(false)
      props.onChanged()
      router.push(buildEntregaHref(props.planId, props.customerKey, "documentos"))
    } catch (e) {
      startLock.current = false
      setBusy(false)
      if (!navigator.onLine) {
        setErr("Sin conexión. Vuelve a intentar cuando tengas señal.")
      } else if (e instanceof ApiError) {
        setErr(e.message)
      } else {
        setErr("No se pudo iniciar la visita")
      }
    }
  }

  // La ficha muestra las opciones locales disponibles según la autorización.
  if (props.offlineReadOnly && !recovery.canViewClosedResult) return null

  if (!props.p4Ready && !recovery.canViewClosedResult) {
    return (
      <div className="banner banner-info" role="status">
        Solo consulta. El registro de entregas no está disponible. Avisa a despacho.
      </div>
    )
  }

  return (
    <div className="card">
      <div className="ficha-summary" style={{ marginBottom: 10 }}>
        {canResume && recovery.active ? (
          <>
            <span className="pill pill-ok">En atención #{recovery.active.id}</span>
            {recovery.active.started_at_local ? (
              <span className="pill">
                Inicio {recovery.active.started_at_local.slice(11, 16)}
              </span>
            ) : null}
          </>
        ) : recovery.lastClosed ? (
          <>
            <span className="pill pill-ok">
              {visitStatusLabel(recovery.lastClosed.status)} #{recovery.lastClosed.id}
            </span>
            {recovery.lastClosed.ended_at_local ? (
              <span className="pill">
                Cierre {String(recovery.lastClosed.ended_at_local).slice(11, 16)}
              </span>
            ) : null}
          </>
        ) : (
          <span className="pill">{visitStatusLabel(null)}</span>
        )}
      </div>

      {!documentsReady && !recovery.canViewClosedResult ? (
        <div className="banner banner-info" role="status">
          Solo consulta. Falta comprobar documentos, montos o productos. Puedes ver la
          ubicación. Pide a despacho que revise los documentos y actualiza la ficha.
        </div>
      ) : null}

      {/* Duplicada abierta + cierre válido: resultado histórico + aviso admin. */}
      {closedWithAdminDup && recovery.lastClosed ? (
        <div className="stack-gap">
          <button
            type="button"
            className="btn btn-primary"
            disabled={busy}
            onClick={() =>
              router.push(
                resultadoHref(
                  props.planId,
                  props.customerKey,
                  recovery.lastClosed!.id,
                ),
              )
            }
          >
            Ver resultado de entrega
          </button>
          <div className="banner banner-info" style={{ fontSize: "0.82rem" }}>
            {props.blockNote ||
              "Existe una visita anterior pendiente de revisión administrativa."}
          </div>
        </div>
      ) : null}

      {/* Visita normal activa (sin cierre válido previo). */}
      {canWrite && canResume && recovery.active ? (
        <button
          type="button"
          className="btn btn-primary"
          onClick={() =>
            router.push(
              buildEntregaHref(props.planId, props.customerKey, "documentos"),
            )
          }
        >
          Retomar entrega
        </button>
      ) : null}

      {closedOnly && recovery.lastClosed ? (
        <div className="stack-gap">
          <p className="muted" style={{ fontSize: "0.82rem", marginTop: 0 }}>
            Entrega cerrada en servidor. Recargar la ficha no crea visitas.
          </p>
          <button
            type="button"
            className="btn btn-primary"
            disabled={busy}
            onClick={() =>
              router.push(
                resultadoHref(
                  props.planId,
                  props.customerKey,
                  recovery.lastClosed!.id,
                ),
              )
            }
          >
            Ver resultado de entrega
          </button>
          {props.allowCreateAfterClose === false ? (
            <div className="banner banner-info" style={{ fontSize: "0.82rem" }}>
              {props.blockNote ||
                "No se puede iniciar otra visita normal: ya hay un cierre válido para este cliente en el despacho."}
            </div>
          ) : !canWrite ? null : !confirmNewAfterClosed ? (
            <button
              type="button"
              className="btn btn-ghost"
              disabled={busy}
              onClick={() => setConfirmNewAfterClosed(true)}
            >
              Iniciar nueva visita
            </button>
          ) : (
            <div className="stack-gap">
              <p style={{ margin: 0, fontSize: "0.85rem" }}>
                Esto creará una visita nueva. Use solo si debe atender de nuevo.
              </p>
              <div className="btn-row">
                <button
                  type="button"
                  className="btn btn-primary"
                  disabled={busy}
                  onClick={() => void onStart()}
                >
                  {busy ? "Guardando…" : "Confirmar nueva visita"}
                </button>
                <button
                  type="button"
                  className="btn btn-ghost"
                  disabled={busy}
                  onClick={() => setConfirmNewAfterClosed(false)}
                >
                  Cancelar
                </button>
              </div>
            </div>
          )}
        </div>
      ) : null}

      {canWrite && !canResume && !closedOnly && !closedWithAdminDup ? (
        <button
          type="button"
          className="btn btn-primary"
          disabled={busy}
          onClick={() => void onStart()}
        >
          {busy ? "Iniciando…" : "Comenzar entrega"}
        </button>
      ) : null}

      {err ? (
        <div className="banner banner-error" style={{ marginTop: 10 }}>
          {err}
        </div>
      ) : null}
    </div>
  )
}
