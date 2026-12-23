"use client"

import { useEffect, useState } from "react"

import { listAvailableDispatchDrivers, type DispatchPlanDriverOption } from "@/lib/api"
import { confirmedDriverId, type DispatchDraft } from "@/lib/dispatch-truck-draft"

export function useDispatchDrivers() {
  const [drivers, setDrivers] = useState<DispatchPlanDriverOption[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState("")
  const [attempt, setAttempt] = useState(0)

  useEffect(() => {
    let current = true
    // Mismo ámbito que las OC de Pre-despacho (Bodega Central).
    void listAvailableDispatchDrivers({ company_id: 3, office_id: 1 })
      .then(({ items }) => {
        if (!current) return
        setDrivers(items)
        if (!items.length) setError("No hay choferes habilitados en la PWA para Bodega Central.")
      })
      .catch((e) => {
        if (current) setError(e instanceof Error ? e.message : "No se pudieron cargar los choferes.")
      })
      .finally(() => {
        if (current) setLoading(false)
      })
    return () => { current = false }
  }, [attempt])

  return {
    drivers, loading, error,
    refresh: () => {
      setDrivers([])
      setLoading(true)
      setError("")
      setAttempt((n) => n + 1)
    },
  }
}

type DriverList = ReturnType<typeof useDispatchDrivers>

export function DriverListError({ list }: { list: DriverList }) {
  if (!list.error) return null
  return (
    <p role="alert" className="text-xs text-amber-800 dark:text-amber-300">
      {list.error}{" "}
      <button type="button" onClick={list.refresh} className="font-semibold underline">
        Reintentar
      </button>
    </p>
  )
}

export function TruckDispatchFields({
  draft, onChange, list, disabled, sameDay, compact,
}: {
  draft: DispatchDraft
  onChange: (value: DispatchDraft) => void
  list: DriverList
  disabled?: boolean
  sameDay?: boolean
  compact?: boolean
}) {
  const id = confirmedDriverId(draft, list.drivers)
  const inputClass = "block h-9 min-w-0 w-full rounded-md border border-input bg-background px-2 text-xs text-foreground disabled:opacity-70"
  return (
    <div className="space-y-1.5">
      <div className={compact ? "grid grid-cols-[minmax(0,1fr)_8.4rem] gap-2" : "grid gap-3 sm:grid-cols-[minmax(0,1fr)_12rem]"}>
        <label className="min-w-0 space-y-1 text-xs font-medium">
          <span>Chofer responsable</span>
          <select
            className={inputClass}
            value={id ?? ""}
            disabled={disabled || list.loading || !list.drivers.length}
            onChange={(e) => onChange({ ...draft, driverUserId: Number(e.target.value) || null })}
          >
            <option value="">{list.loading ? "Cargando…" : "Elegir chofer"}</option>
            {list.drivers.map((d) => (
              <option key={d.user_id} value={d.user_id}>
                {d.display_name || d.nombre_usuario || "Chofer #" + d.user_id}
              </option>
            ))}
          </select>
        </label>
        <label className="min-w-0 space-y-1 text-xs font-medium">
          <span>Fecha de despacho</span>
          <input
            type="date"
            disabled={disabled}
            className={inputClass}
            value={draft.planningDate}
            onChange={(e) => onChange({ ...draft, planningDate: e.target.value })}
          />
        </label>
      </div>
      {draft.driverUserId && !list.loading && !list.error && !id ? (
        <p role="alert" className="text-xs text-destructive">El chofer ya no está habilitado. Elige otro.</p>
      ) : sameDay && id ? (
        <p role="status" className="text-xs text-amber-800 dark:text-amber-300">
          Este chofer figura en otro camión para la misma fecha. Revisa los horarios.
        </p>
      ) : null}
    </div>
  )
}
