"use client"

import { Fragment, memo, useMemo } from "react"
import { ChevronDown, MapPin, MessageSquareText, UserRound } from "lucide-react"

import type {
  DistribuidoraDispatchPrepPlanningRow,
  DistribuidoraTruck,
} from "@/lib/api"
import { distribuidoraTruckCapacityLabel } from "@/lib/api"
import {
  deliveryDayBadgeClass,
  formatPreDespachoDeliveryDay,
} from "@/lib/delivery-day-detect"
import { normMunicipality } from "@/lib/distribuidora-logistics"
import {
  computeAmountThresholds,
  resolveRowPriority,
  type PreDespachoAmountThresholds,
} from "@/lib/pre-despacho-priority"
import {
  operationalStatusBadgeClass,
  resolveOperationalStatus,
} from "@/lib/pre-despacho-operational-status"
import {
  PurchaseAssociatedDocumentCell,
  PurchaseInvoiceScoreCell,
} from "@/components/distribuidora/orders/PurchaseInvoiceTableCells"
import { PreDespachoEmptyState } from "@/components/distribuidora/orders/PreDespachoEmptyState"
import type { PreDespachoWeightSheetMode } from "@/components/distribuidora/orders/PreDespachoWeightSheet"
import {
  resolvePreDespachoWeightBadge,
  summarizeGroupWeights,
  weightBadgeClass,
  weightBadgeEmoji,
} from "@/lib/pre-despacho-weight"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu"
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from "@/components/ui/tooltip"
import { cn } from "@/lib/utils"

const TRUCK_UNSET = "__unset__"

const TH =
  "h-9 px-2 text-left align-middle text-[11px] font-semibold uppercase tracking-wide text-muted-foreground"
const TD = "align-middle text-[13px] max-lg:min-w-0 max-lg:col-span-4 lg:px-2 lg:py-2"
const TH_STICKY_TRUCK =
  "sticky right-0 z-20 bg-card shadow-[-4px_0_8px_-4px_rgba(0,0,0,0.12)]"
const TD_STICKY_TRUCK =
  "lg:sticky lg:right-0 lg:z-10 lg:bg-card lg:shadow-[-4px_0_8px_-4px_rgba(0,0,0,0.08)]"

const clp = new Intl.NumberFormat("es-CL", {
  style: "currency",
  currency: "CLP",
  maximumFractionDigits: 0,
})

function formatClp(n: number): string {
  return clp.format(Number.isFinite(n) ? n : 0)
}

function formatKg(n: number | null | undefined): string {
  // Number(null) === 0 → no tratar null/undefined como 0 kg real
  if (n == null) return "Peso no disponible"
  const v = typeof n === "number" ? n : Number(n)
  if (!Number.isFinite(v)) return "Peso no disponible"
  return `${v.toLocaleString("es-CL", { maximumFractionDigits: 1 })} kg`
}

function formatLastUpdate(row: DistribuidoraDispatchPrepPlanningRow): string {
  const raw = row.last_bs_update
  if (!raw?.trim()) return "—"
  const d = new Date(raw)
  if (Number.isNaN(d.getTime())) return raw
  return d.toLocaleString("es-CL", {
    day: "2-digit",
    month: "short",
    hour: "2-digit",
    minute: "2-digit",
  })
}

function rowHasGeo(r: DistribuidoraDispatchPrepPlanningRow): boolean {
  return Boolean(r.has_georef && r.lat != null && r.lng != null)
}

function isValidTruckId(
  tid: number | null | undefined,
  trucks: DistribuidoraTruck[],
): tid is number {
  return (
    tid != null &&
    Number.isFinite(tid) &&
    tid > 0 &&
    trucks.some((t) => t.id === tid)
  )
}

function TruncateTooltip({
  text,
  className,
}: {
  text: string
  className?: string
}) {
  const display = text?.trim() || "—"
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <span className={cn("block min-w-0 lg:truncate", className)}>{display}</span>
      </TooltipTrigger>
      <TooltipContent side="top" className="max-w-sm text-xs">
        {display}
      </TooltipContent>
    </Tooltip>
  )
}

function GroupTruckAssignMenu({
  municipalityLabel,
  groupRows,
  trucksOrdered,
  lastSuggestedTruckId,
  disabled,
  onPickTruck,
}: {
  municipalityLabel: string
  groupRows: DistribuidoraDispatchPrepPlanningRow[]
  trucksOrdered: DistribuidoraTruck[]
  lastSuggestedTruckId: number | null
  disabled: boolean
  onPickTruck: (truckId: number) => void
}) {
  const noGeoCount = groupRows.filter((r) => !rowHasGeo(r)).length
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={disabled}
          className="h-11 gap-0.5 px-3 text-xs lg:h-8 lg:text-[11px]"
          aria-label={`Asignar camión en ${municipalityLabel}`}
        >
          Asignar grupo
          <ChevronDown className="size-3 opacity-70" aria-hidden />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent
        align="end"
        className="w-[min(20rem,calc(100vw-2rem))] p-2"
      >
        {noGeoCount > 0 ? (
          <Alert className="mb-2 border-amber-500/40 bg-amber-50/90 dark:bg-amber-950/40">
            <AlertTitle className="text-xs">Georreferencia</AlertTitle>
            <AlertDescription className="text-xs">
              {noGeoCount} sin coordenadas (se agregan como pendientes de georef)
            </AlertDescription>
          </Alert>
        ) : null}
        <div className="flex flex-col gap-0.5">
          {trucksOrdered.map((t) => (
            <DropdownMenuItem
              key={t.id}
              onSelect={() => onPickTruck(t.id)}
              className={cn(
                "cursor-pointer text-xs max-lg:min-h-11",
                lastSuggestedTruckId === t.id &&
                  "bg-muted/70 ring-1 ring-inset ring-primary/30",
              )}
            >
              {t.name} ({t.plate})
            </DropdownMenuItem>
          ))}
        </div>
      </DropdownMenuContent>
    </DropdownMenu>
  )
}

function WeightCell({
  row,
  onOpenWeight,
}: {
  row: DistribuidoraDispatchPrepPlanningRow
  onOpenWeight: (
    row: DistribuidoraDispatchPrepPlanningRow,
    mode: PreDespachoWeightSheetMode,
  ) => void
}) {
  const weightStatus = row.weight?.status
  const weight = summarizeGroupWeights([row])
  const unavailable = weight.unavailableCount > 0
  const kg = unavailable ? null : weight.knownKg
  const badge = resolvePreDespachoWeightBadge(row)
  const coverage = Number(row.porcentaje_cobertura_peso ?? 0)
  return (
    <div className="flex min-w-0 flex-col items-end gap-0.5">
      <button
        type="button"
        onClick={() => onOpenWeight(row, "full")}
        className="-mx-2 inline-flex min-h-11 items-center rounded-sm px-2 text-right text-sm font-semibold tabular-nums text-foreground underline-offset-2 hover:text-primary hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring max-lg:underline max-lg:decoration-muted-foreground/50 lg:min-h-6 lg:text-xs"
        title="Ver detalle de peso"
      >
        {formatKg(kg)}
      </button>
      {badge?.kind === "incomplete" ? (
        <button
          type="button"
          onClick={() => onOpenWeight(row, "incomplete")}
          className="max-w-full rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring max-lg:min-h-10"
          title={`Corregir ${badge.count ?? 0} producto(s) sin peso`}
        >
          <Badge
            variant="outline"
            className={cn(
              "max-w-full cursor-pointer px-1 py-0 text-[11px] font-medium leading-4 transition-opacity hover:opacity-90 max-lg:whitespace-normal",
              weightBadgeClass(badge.kind),
            )}
          >
            {weightBadgeEmoji(badge.kind)}{" "}
            {unavailable
              ? `Sin peso (${badge.count})`
              : weightStatus === "partial"
                ? `Peso parcial (${badge.count})`
                : badge.label}
          </Badge>
        </button>
      ) : unavailable ? (
        <Badge
          variant="outline"
          className="max-w-full truncate border-destructive/40 bg-destructive/5 px-1 py-0 text-[11px] font-medium leading-4 text-destructive"
        >
          ⚠ Sin peso
        </Badge>
      ) : weight.partialCount > 0 ? (
        <Badge
          variant="outline"
          className="max-w-full truncate border-amber-300 bg-amber-50 px-1 py-0 text-[11px] font-medium leading-4 text-amber-900 dark:border-amber-800 dark:bg-amber-950/40 dark:text-amber-100"
        >
          ⚠ Peso parcial
        </Badge>
      ) : badge ? (
        <Badge
          variant="outline"
          className={cn(
            "max-w-full px-1 py-0 text-[11px] font-medium leading-4 max-lg:whitespace-normal",
            weightBadgeClass(badge.kind),
          )}
        >
          {weightBadgeEmoji(badge.kind)} {badge.label}
        </Badge>
      ) : coverage > 0 && coverage < 100 ? (
        <span className="text-[11px] text-muted-foreground tabular-nums">
          {coverage.toFixed(0)}% cobertura
        </span>
      ) : null}
    </div>
  )
}

function MunicipalityCell({
  municipality,
  clusterLabel,
}: {
  municipality?: string | null
  clusterLabel: string
}) {
  const muni = normMunicipality(municipality)
  const cluster = clusterLabel?.trim()
  const showCluster = cluster && cluster !== "—" && cluster !== muni
  return (
    <div className="flex min-w-0 flex-col gap-0.5">
      <TruncateTooltip
        text={muni}
        className={showCluster && cluster.startsWith(muni + " ") ? "max-lg:hidden" : undefined}
      />
      {showCluster ? (
        <Tooltip>
          <TooltipTrigger asChild>
            <span className="block max-w-full lg:truncate lg:text-[11px] lg:text-muted-foreground/80">
              {cluster}
            </span>
          </TooltipTrigger>
          <TooltipContent side="top" className="text-xs">
            Cluster: {cluster}
          </TooltipContent>
        </Tooltip>
      ) : null}
    </div>
  )
}

function OperationalStatusCell({
  row,
  thresholds,
  hasGeo,
}: {
  row: DistribuidoraDispatchPrepPlanningRow
  thresholds: PreDespachoAmountThresholds
  hasGeo: boolean
}) {
  const status = resolveOperationalStatus(row, thresholds, hasGeo)
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <Badge
          variant="outline"
          className={cn(
            "max-w-full truncate px-1 py-0 text-[11px] font-medium leading-4",
            operationalStatusBadgeClass(status.kind),
          )}
        >
          <span className="mr-0.5" aria-hidden>
            {status.emoji}
          </span>
          {status.label}
        </Badge>
      </TooltipTrigger>
      <TooltipContent side="top" className="max-w-sm text-xs">
        {status.detail}
      </TooltipContent>
    </Tooltip>
  )
}

function DeliveryDayCell({ row }: { row: DistribuidoraDispatchPrepPlanningRow }) {
  const label = formatPreDespachoDeliveryDay(row)
  const token = row.dia_entrega_detectado
  const fuente = row.dia_entrega_fuente
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <Badge
          variant="outline"
          className={cn(
            "max-w-full px-1.5 py-0 text-[11px] font-semibold leading-5 max-lg:whitespace-normal lg:truncate",
            deliveryDayBadgeClass(token),
          )}
        >
          {label}
        </Badge>
      </TooltipTrigger>
      <TooltipContent side="top" className="max-w-sm text-xs">
        <p>Fuente: {fuente ?? "—"}</p>
        {row.observaciones?.trim() ? (
          <p className="mt-1 text-muted-foreground">{row.observaciones.trim()}</p>
        ) : null}
      </TooltipContent>
    </Tooltip>
  )
}

function TruckSelectCell({
  r,
  trucks,
  truckIdByDoc,
  onTruckChange,
}: {
  r: DistribuidoraDispatchPrepPlanningRow
  trucks: DistribuidoraTruck[]
  truckIdByDoc: Record<number, number | null>
  onTruckChange: (row: DistribuidoraDispatchPrepPlanningRow, raw: string) => void
}) {
  const docId = r.document_id
  const tid = truckIdByDoc[docId]
  const truck = tid != null ? trucks.find((t) => t.id === tid) : undefined
  const capLabel = truck ? distribuidoraTruckCapacityLabel(truck) : null

  if (trucks.length === 0) {
    return <span className="text-[11px] text-muted-foreground">Sin camiones</span>
  }

  return (
    <select
      className="h-11 w-full min-w-0 max-w-full rounded-md border border-input bg-background px-2 text-sm font-medium shadow-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50 dark:[color-scheme:dark] lg:h-9 lg:min-w-[10rem] lg:max-w-[14rem] lg:text-[13px]"
      value={
        tid != null && trucks.some((x) => x.id === tid) ? String(tid) : TRUCK_UNSET
      }
      onChange={(e) => onTruckChange(r, e.target.value)}
      aria-label={`Camión OC ${r.oc ?? docId}`}
      title={capLabel ?? "Seleccionar camión"}
    >
      <option value={TRUCK_UNSET}>— Sin asignar</option>
      {trucks.map((t) => (
        <option key={t.id} value={t.id}>
          {t.name} ({t.plate})
        </option>
      ))}
    </select>
  )
}

function SelectionCheckbox({
  label,
  mobileLabel,
  checked,
  mixed = false,
  disabled = false,
  onChange,
}: {
  label: string
  mobileLabel: string
  checked: boolean
  mixed?: boolean
  disabled?: boolean
  onChange: (checked: boolean) => void
}) {
  return (
    <label className="flex min-h-11 cursor-pointer items-center gap-2 text-[13px] font-semibold lg:w-11 lg:justify-center">
      <input
        type="checkbox"
        aria-label={label}
        ref={(input) => {
          if (input) input.indeterminate = mixed
        }}
        checked={checked}
        disabled={disabled}
        onChange={(event) => onChange(event.currentTarget.checked)}
        className="size-5 shrink-0 cursor-pointer rounded accent-primary focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring disabled:cursor-not-allowed lg:size-4"
      />
      <span className="lg:hidden">{mobileLabel}</span>
    </label>
  )
}

// Cambiar la selección o el camión no requiere recalcular los datos y tooltips de cada OC.
const PlanningOrderCells = memo(function PlanningOrderCells({
  r,
  clusterLabel,
  thresholds,
  onOpenWeight,
}: Pick<PreDespachoPlanningTableProps, "onOpenWeight"> & {
  r: DistribuidoraDispatchPrepPlanningRow
  clusterLabel: string
  thresholds: PreDespachoAmountThresholds
}) {
  const dir = r.direccion?.trim() || "Sin dirección"
  const seller = r.seller_name?.trim() || "Sin vendedor"
  const obs = r.observaciones?.trim()

  return (
    <>
      <td className={cn(TD, "font-mono text-xs font-semibold tabular-nums max-lg:hidden")}>
        {r.oc ?? r.document_id}
      </td>
      <td className={cn(TD, "max-lg:order-3 lg:max-w-[11rem]")}>
        <TruncateTooltip
          text={r.nombre_fantasia?.trim() || "Sin nombre de cliente"}
          className="font-semibold text-foreground max-lg:text-[15px] max-lg:leading-5"
        />
      </td>
      <td className={cn(TD, "text-muted-foreground max-lg:order-4 max-lg:col-span-2 max-lg:font-medium lg:max-w-[7rem]")}>
        <MunicipalityCell municipality={r.municipality} clusterLabel={clusterLabel} />
      </td>
      <td className={cn(TD, "max-lg:order-2 max-lg:col-span-2 max-lg:text-right lg:max-w-[8rem]")}>
        <span className="sr-only">Día de entrega </span>
        <DeliveryDayCell row={r} />
      </td>
      <td className={cn(TD, "text-right text-xs font-semibold tabular-nums max-lg:order-9 max-lg:row-start-7 max-lg:col-span-2 max-lg:text-left max-lg:text-sm lg:whitespace-nowrap")}>
        <span className="block text-[11px] font-normal text-muted-foreground lg:hidden">Monto</span>
        {formatClp(Number(r.total_amount ?? 0))}
      </td>
      <td className={cn(TD, "text-right max-lg:order-10 max-lg:row-start-7 max-lg:col-span-2 lg:whitespace-nowrap")}>
        <WeightCell row={r} onOpenWeight={onOpenWeight} />
      </td>
      <td className={cn(TD, "max-lg:order-5 max-lg:col-span-2 max-lg:text-right lg:whitespace-nowrap")}>
        <OperationalStatusCell row={r} thresholds={thresholds} hasGeo={rowHasGeo(r)} />
      </td>
      <td className={cn(TD, "text-[11px] text-muted-foreground max-lg:order-12 max-lg:row-start-9 max-lg:col-span-2 max-lg:pt-1 lg:whitespace-nowrap")}>
        <span className="lg:hidden">Bsale </span>
        {formatLastUpdate(r)}
      </td>
      <td className={cn(TD, "text-muted-foreground max-lg:order-8 max-lg:self-start lg:max-w-[10rem]", !obs && "max-lg:hidden")}>
        <div className="flex items-start gap-1.5">
          <MessageSquareText className="mt-0.5 size-3.5 shrink-0 lg:hidden" aria-hidden />
          <span className="sr-only">Observación </span>
          <TruncateTooltip text={obs || "—"} />
        </div>
      </td>
      <td className={cn(TD, "text-muted-foreground max-lg:order-6 lg:max-w-[10rem]")}>
        <div className="flex items-start gap-1.5">
          <MapPin className="mt-0.5 size-3.5 shrink-0 lg:hidden" aria-hidden />
          <span className="sr-only">Dirección </span>
          <TruncateTooltip text={dir} />
        </div>
      </td>
      <td className={cn(TD, "max-lg:order-7 max-lg:text-muted-foreground lg:max-w-[8rem]")}>
        <div className="flex items-start gap-1.5">
          <UserRound className="mt-0.5 size-3.5 shrink-0 lg:hidden" aria-hidden />
          <span className="sr-only">Vendedor </span>
          <TruncateTooltip text={seller} />
        </div>
      </td>
      <td className={cn(TD, "max-lg:order-13 max-lg:row-start-9 max-lg:col-span-1 max-lg:pt-1 max-lg:text-right max-lg:text-[11px] max-lg:text-muted-foreground lg:whitespace-nowrap")}>
        <span className="lg:hidden">Doc. </span>
        <PurchaseAssociatedDocumentCell row={r} compact />
      </td>
      <td className={cn(TD, "text-right max-lg:order-14 max-lg:row-start-9 max-lg:col-span-1 max-lg:pt-1 max-lg:text-[11px] max-lg:text-muted-foreground")}>
        <span className="lg:hidden">Score </span>
        <PurchaseInvoiceScoreCell row={r} compact />
      </td>
    </>
  )
})

function PlanningTableRow({
  r,
  trucks,
  truckIdByDoc,
  clusterLabel,
  thresholds,
  selected,
  onSelect,
  onTruckChange,
  onOpenWeight,
}: Pick<PreDespachoPlanningTableProps, "trucks" | "truckIdByDoc" | "onTruckChange" | "onOpenWeight"> & {
  r: DistribuidoraDispatchPrepPlanningRow
  clusterLabel: string
  thresholds: PreDespachoAmountThresholds
  selected: boolean
  onSelect: (checked: boolean) => void
}) {
  const geo = rowHasGeo(r)
  const docId = r.document_id
  const inPlan = geo && isValidTruckId(truckIdByDoc[docId], trucks)
  const priority = resolveRowPriority(r, thresholds)
  return (
    <tr
      data-selected={selected}
      className={cn(
        "border-b border-border/50 bg-card transition-colors duration-75",
        "max-lg:grid max-lg:grid-cols-4 max-lg:grid-rows-[repeat(5,auto)_1fr_repeat(3,auto)] max-lg:items-center max-lg:gap-x-2 max-lg:gap-y-1 max-lg:rounded-xl max-lg:border max-lg:border-lq-line max-lg:px-3 max-lg:pb-3 max-lg:shadow-lq-xs max-lg:[overflow-wrap:anywhere]",
        geo ? "hover:bg-muted/40" : "bg-destructive/5 hover:bg-destructive/10",
        inPlan && "border-l-2 border-l-primary bg-primary/[0.04]",
        priority.primary === "high_amount" &&
          !inPlan &&
          "bg-amber-50/25 dark:bg-amber-950/10",
        priority.primary === "stale_pending" &&
          !inPlan &&
          "bg-muted/30 hover:bg-muted/50",
        selected &&
          "border-l-2 border-l-sky-600 bg-sky-50 hover:bg-sky-100 dark:bg-sky-950 dark:hover:bg-sky-900 max-lg:ring-1 max-lg:ring-sky-600",
      )}
    >
      <td className="align-middle max-lg:order-1 max-lg:col-span-2 max-lg:min-w-0 lg:w-11">
        <SelectionCheckbox
          label={`Seleccionar OC ${r.oc ?? r.document_id}`}
          mobileLabel={`OC ${r.oc ?? docId}`}
          checked={selected}
          onChange={onSelect}
        />
      </td>
      <PlanningOrderCells
        r={r}
        clusterLabel={clusterLabel}
        thresholds={thresholds}
        onOpenWeight={onOpenWeight}
      />
      <td className={cn(TD, TD_STICKY_TRUCK, "max-lg:order-11 max-lg:row-start-8", selected && "lg:bg-sky-50 dark:lg:bg-sky-950")}>
        <TruckSelectCell
          r={r}
          trucks={trucks}
          truckIdByDoc={truckIdByDoc}
          onTruckChange={onTruckChange}
        />
      </td>
    </tr>
  )
}

export type PlanningTableBlock = {
  key: string
  rows: DistribuidoraDispatchPrepPlanningRow[]
  total: number
}

type PreDespachoPlanningTableProps = {
  blocks: PlanningTableBlock[]
  selectedIds: ReadonlySet<number>
  onSelectionChange: (ids: Set<number>) => void
  groupByMunicipality: boolean
  trucks: DistribuidoraTruck[]
  trucksOrderedForGroupMenu: DistribuidoraTruck[]
  lastSuggestedGroupTruckId: number | null
  truckIdByDoc: Record<number, number | null>
  clusterByDoc: Map<number, string>
  allRowsForThresholds: DistribuidoraDispatchPrepPlanningRow[]
  loading?: boolean
  statusFilterActive?: boolean
  onGroupTruckPick: (
    municipalityLabel: string,
    truckId: number,
    groupRows: DistribuidoraDispatchPrepPlanningRow[],
  ) => void
  onTruckChange: (row: DistribuidoraDispatchPrepPlanningRow, raw: string) => void
  onOpenWeight: (
    row: DistribuidoraDispatchPrepPlanningRow,
    mode: PreDespachoWeightSheetMode,
  ) => void
}

const COL_COUNT = 15

export function PreDespachoPlanningTable({
  blocks,
  selectedIds,
  onSelectionChange,
  groupByMunicipality,
  trucks,
  trucksOrderedForGroupMenu,
  lastSuggestedGroupTruckId,
  truckIdByDoc,
  clusterByDoc,
  allRowsForThresholds,
  loading,
  statusFilterActive,
  onGroupTruckPick,
  onTruckChange,
  onOpenWeight,
}: PreDespachoPlanningTableProps) {
  const thresholds = useMemo(
    () => computeAmountThresholds(allRowsForThresholds),
    [allRowsForThresholds],
  )
  const visibleIds = useMemo(
    () => blocks.flatMap((block) => block.rows.map((row) => row.document_id)),
    [blocks],
  )
  const rowCount = visibleIds.length
  const checkedCount = visibleIds.filter((id) => selectedIds.has(id)).length

  // El selector de cabecera solo modifica las OC de la vista actual.
  function setSelection(ids: number[], checked: boolean) {
    const next = new Set(selectedIds)
    for (const id of ids) {
      if (checked) next.add(id)
      else next.delete(id)
    }
    onSelectionChange(next)
  }

  if (!loading && rowCount === 0) {
    return (
      <PreDespachoEmptyState
        variant={statusFilterActive ? "filtered-out" : "no-data"}
      />
    )
  }

  return (
    <div className="relative w-full min-w-0 max-w-full lg:max-h-[min(72vh,56rem)] lg:overflow-auto lg:rounded-xl lg:border lg:border-lq-line lg:bg-card lg:shadow-lq-xs">
      <table className="w-full border-collapse max-lg:block lg:min-w-[1150px]" aria-label="Órdenes de pre-despacho">
        <thead className="max-lg:block lg:sticky lg:top-0 lg:z-30 lg:bg-card lg:shadow-sm">
          <tr className="max-lg:block max-lg:[&>th:not(:first-child)]:hidden lg:border-b lg:border-border/80">
            <th scope="col" className="text-left align-middle max-lg:block lg:w-11">
              <SelectionCheckbox
                label="Seleccionar todas las OC visibles"
                mobileLabel={`Seleccionar todas las OC visibles (${rowCount})`}
                checked={!loading && rowCount > 0 && checkedCount === rowCount}
                mixed={!loading && checkedCount > 0 && checkedCount < rowCount}
                disabled={loading || rowCount === 0}
                onChange={(checked) => setSelection(visibleIds, checked)}
              />
            </th>
            <th className={TH}>OC</th>
            <th className={TH}>Cliente</th>
            <th className={TH}>Comuna</th>
            <th className={TH}>Día entrega</th>
            <th className={cn(TH, "text-right")}>Monto</th>
            <th className={cn(TH, "text-right")}>Peso kg</th>
            <th className={TH}>Oper.</th>
            <th className={TH}>Últ. Bsale</th>
            <th className={TH}>Observación</th>
            <th className={TH}>Dirección</th>
            <th className={TH}>Vendedor</th>
            <th className={TH}>Doc.</th>
            <th className={cn(TH, "text-right")}>Sc</th>
            <th className={cn(TH, TH_STICKY_TRUCK)}>Camión</th>
          </tr>
        </thead>
        <tbody className="max-lg:grid max-lg:grid-cols-[repeat(auto-fit,minmax(min(100%,20rem),1fr))] max-lg:gap-3">
          {loading ? (
            <tr className="max-lg:col-span-full max-lg:block">
              <td
                colSpan={COL_COUNT}
                className="px-2 py-12 text-center text-xs text-muted-foreground max-lg:block"
              >
                Cargando órdenes…
              </td>
            </tr>
          ) : (
            blocks.map((block) => (
              <Fragment key={block.key}>
                {groupByMunicipality && block.key !== "_all" ? (
                  <tr className="bg-muted/50 max-lg:col-span-full max-lg:block max-lg:rounded-xl max-lg:[overflow-wrap:anywhere]">
                    <td colSpan={COL_COUNT} className="px-2 py-1.5 max-lg:block">
                      <div className="flex flex-wrap items-center gap-2 max-lg:justify-between">
                        <span className="text-xs font-semibold max-lg:min-w-0 max-lg:flex-1">
                          {block.key}
                          <span className="font-normal text-muted-foreground max-lg:block lg:ml-2">
                            {block.rows.length} ped. · {formatClp(block.total)}
                            {(() => {
                              const gw = summarizeGroupWeights(block.rows)
                              const known = `${gw.knownKg.toLocaleString("es-CL", {
                                maximumFractionDigits: 1,
                              })} kg`
                              if (!gw.incomplete) {
                                return ` · ${known}`
                              }
                              return (
                                <>
                                  {" · "}
                                  <span className="text-amber-800 dark:text-amber-200">
                                    Peso total incompleto
                                  </span>
                                  {` · conocido ${known}`}
                                  {gw.unavailableCount > 0
                                    ? ` · ${gw.unavailableCount} pedido${
                                        gw.unavailableCount === 1 ? "" : "s"
                                      } sin peso disponible`
                                    : null}
                                </>
                              )
                            })()}
                          </span>
                        </span>
                        <GroupTruckAssignMenu
                          municipalityLabel={block.key}
                          groupRows={block.rows}
                          trucksOrdered={trucksOrderedForGroupMenu}
                          lastSuggestedTruckId={lastSuggestedGroupTruckId}
                          disabled={trucks.length === 0}
                          onPickTruck={(truckId) =>
                            onGroupTruckPick(block.key, truckId, block.rows)
                          }
                        />
                      </div>
                    </td>
                  </tr>
                ) : null}
                {block.rows.map((r) => (
                  <PlanningTableRow
                    key={r.document_id}
                    r={r}
                    trucks={trucks}
                    truckIdByDoc={truckIdByDoc}
                    clusterLabel={clusterByDoc.get(r.document_id) ?? "—"}
                    thresholds={thresholds}
                    selected={selectedIds.has(r.document_id)}
                    onSelect={(checked) => setSelection([r.document_id], checked)}
                    onTruckChange={onTruckChange}
                    onOpenWeight={onOpenWeight}
                  />
                ))}
              </Fragment>
            ))
          )}
        </tbody>
      </table>
    </div>
  )
}
