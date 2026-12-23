"use client"

import { useState } from "react"
import { ArrowRight, Truck } from "lucide-react"
import { Button } from "@/components/ui/button"
import {
  Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle,
} from "@/components/ui/dialog"
import {
  DriverListError, TruckDispatchFields, useDispatchDrivers,
} from "@/components/distribuidora/planificacion/TruckDispatchFields"
import { formatPreDespachoDeliveryDay } from "@/lib/delivery-day-detect"
import {
  dispatchForOrders, groupDispatchOrders, hasSameDayTrip, type DispatchByTruck,
} from "@/lib/dispatch-truck-draft"
import { summarizeGroupWeights } from "@/lib/pre-despacho-weight"
import type { PlanificacionStoredOrder } from "@/lib/planificacion-despacho-storage"
import type { DistribuidoraTruck } from "@/lib/api"

const money = new Intl.NumberFormat("es-CL", { style: "currency", currency: "CLP" })
const kg = new Intl.NumberFormat("es-CL", { maximumFractionDigits: 1 })

export function PreDespachoReview({
  orders, trucks, visibleIds, outside, onCancel, onContinue,
}: {
  orders: PlanificacionStoredOrder[]
  trucks: DistribuidoraTruck[]
  visibleIds: Set<number>
  outside: number
  onCancel: () => void
  onContinue: (dispatch: DispatchByTruck) => void
}) {
  const list = useDispatchDrivers()
  const [drafts, setDrafts] = useState(() => dispatchForOrders(orders))
  const groups = groupDispatchOrders(orders)
  const hidden = orders.filter((o) => !visibleIds.has(o.document_id)).length
  const [acknowledged, setAcknowledged] = useState(false)
  const [error, setError] = useState("")

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onCancel() }}>
      <DialogContent className="max-h-[90dvh] grid-rows-[auto_minmax(0,1fr)_auto] gap-0 overflow-hidden p-0 sm:max-w-2xl">
        <DialogHeader className="border-b px-5 py-4 pr-12 text-left">
          <DialogTitle>Preparar despacho</DialogTitle>
          <DialogDescription>
            {orders.length} OC · {groups.length === 1 ? "1 camión" : groups.length + " camiones"}.
            {" "}Puedes revisar la ruta ahora. Para confirmar cada camión necesitas chofer y fecha.
          </DialogDescription>
        </DialogHeader>
        <div className="min-h-0 space-y-3 overflow-y-auto bg-muted/30 p-4">
          <DriverListError list={list} />
          {hidden > 0 ? (
            <p role="status" className="text-xs text-amber-800 dark:text-amber-300">
              Se incluyen {hidden} OC asignadas que el filtro de la tabla oculta. Revisa el detalle.
            </p>
          ) : null}
          {groups.map(({ truckId, rows }) => {
            const truck = trucks.find((t) => t.id === truckId)
            const weight = summarizeGroupWeights(rows)
            const partial = weight.incomplete
            const over = truck && truck.max_weight_kg > 0 && weight.knownKg > truck.max_weight_kg
            const cities = new Set(rows.map((o) => o.municipality?.trim()).filter(Boolean))
            const days = new Set(rows.map(formatPreDespachoDeliveryDay))
            const total = rows.reduce((sum, o) => sum + Number(o.total_amount ?? 0), 0)
            return (
              <section key={truckId} aria-label={rows[0].camion} className="space-y-3 rounded-xl border bg-card p-4 shadow-sm">
                <div className="flex flex-wrap items-center justify-between gap-1">
                  <h3 className="flex items-center gap-2 text-sm font-bold">
                    <Truck className="size-4 text-primary" aria-hidden />
                    {truck?.name ?? rows[0].camion} {truck?.plate ? "· " + truck.plate : ""}
                  </h3>
                  <span className="text-sm font-semibold tabular-nums">{money.format(total)}</span>
                </div>
                <div className="space-y-1 text-xs text-muted-foreground">
                  <p>{Array.from(cities).join(", ") || "Sin comuna"} · {Array.from(days).join(", ")}</p>
                  <p className={over || partial ? "font-medium text-amber-800 dark:text-amber-300" : ""}>
                    {weight.unavailableCount === rows.length ? "Peso pendiente" : kg.format(weight.knownKg) + " kg"}
                    {truck && truck.max_weight_kg > 0 ? " / " + kg.format(truck.max_weight_kg) + " kg" : ""}
                    {partial ? " · Peso incompleto" : ""}{over ? " · Supera la capacidad" : ""}
                  </p>
                </div>
                <TruckDispatchFields
                  list={list}
                  draft={drafts[truckId]}
                  onChange={(draft) => setDrafts((prev) => ({ ...prev, [truckId]: draft }))}
                  sameDay={hasSameDayTrip(drafts, truckId)}
                />
                <details className="border-t pt-2 text-xs">
                  <summary className="cursor-pointer font-medium">Ver {rows.length} OC y sus clientes</summary>
                  <ul className="mt-1 divide-y">
                    {rows.map((o) => (
                      <li key={o.document_id} className="flex flex-wrap justify-between gap-1 py-2">
                        <span>OC {o.oc ?? o.document_id} · {o.nombre_fantasia || "Sin nombre"}</span>
                        <span>{formatPreDespachoDeliveryDay(o)} · {o.total_amount == null ? "Sin monto" : money.format(o.total_amount)}</span>
                        {!visibleIds.has(o.document_id) ? <span className="w-full text-amber-700 dark:text-amber-300">Oculta por el filtro</span> : null}
                      </li>
                    ))}
                  </ul>
                </details>
              </section>
            )
          })}
        </div>
        <div className="space-y-2 border-t px-5 py-3">
          {outside > 0 ? (
            <label className="flex items-start gap-2 rounded-lg border border-amber-500/40 bg-amber-500/5 p-2.5 text-xs leading-5">
              <input type="checkbox" checked={acknowledged} onChange={e => setAcknowledged(e.target.checked)} className="mt-0.5 size-4 shrink-0" />
              Continuar solo con estas {orders.length} OC. Quedan fuera {outside} OC asignadas que la consulta no cargó.
            </label>
          ) : null}
          {error ? <p role="alert" className="text-sm text-destructive">{error}</p> : null}
          <DialogFooter>
            <Button variant="outline" type="button" onClick={onCancel}>Volver a las OC</Button>
            <Button type="button" disabled={outside > 0 && !acknowledged} onClick={() => {
              try {
                onContinue(drafts)
              } catch {
                setError("No se pudo guardar la selección en esta pestaña. Revisa el almacenamiento del navegador.")
              }
            }}>Revisar en mapa <ArrowRight className="size-4" aria-hidden /></Button>
          </DialogFooter>
        </div>
      </DialogContent>
    </Dialog>
  )
}
