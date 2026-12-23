"use client"

import { useCallback, useEffect, useMemo, useRef, useState } from "react"
import { useRouter } from "next/navigation"
import { ArrowRight, Loader2, RefreshCw, Search, Truck, Undo2 } from "lucide-react"

import {
  distribuidoraTruckCapacityLabel,
  getDistribuidoraDispatchPrepObservaciones,
  getDistribuidoraDispatchPrepPlanningRows,
  getDistribuidoraTrucks,
  postDistribuidoraSyncOrders,
  waitDistribuidoraTypedSyncComplete,
  type DistribuidoraDispatchPrepMunicipalityRow,
  type DistribuidoraDispatchPrepPlanningRow,
  type DistribuidoraTruck,
} from "@/lib/api"
import { subscribeOrderWeightUpdated } from "@/lib/order-weight-events"
import {
  aggregateObservationTags,
  weekdayTokenFromTagLabel,
} from "@/lib/dispatch-prep-tags"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import {
  PreDespachoLoadingOverlay,
  type PreDespachoLoadingPhase,
} from "@/components/distribuidora/orders/PreDespachoLoadingOverlay"
import { PreDespachoReview } from "@/components/distribuidora/orders/PreDespachoReview"
import { PreDespachoLoadBoard, SelectedOrdersBar } from "@/components/distribuidora/orders/PreDespachoLoadBoard"
import {
  buildLoadBoard, matchesLoad, rowHasGeo, type LoadFilter, type TruckAssignments,
} from "@/lib/pre-despacho-carga"
import { formatPreDespachoDeliveryDay } from "@/lib/delivery-day-detect"
import { summarizeGroupWeights } from "@/lib/pre-despacho-weight"
import { PreDespachoPlanningTable } from "@/components/distribuidora/orders/PreDespachoPlanningTable"
import { PreDespachoStatusChips } from "@/components/distribuidora/orders/PreDespachoStatusChips"
import {
  PreDespachoWeightSheet,
  type PreDespachoWeightSheetMode,
} from "@/components/distribuidora/orders/PreDespachoWeightSheet"
import { Button } from "@/components/ui/button"
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import { Switch } from "@/components/ui/switch"
import { TooltipProvider } from "@/components/ui/tooltip"
import { cn } from "@/lib/utils"
import {
  aggregateDispatchPrepByMunicipality,
  computeResumenKpis,
  filterPlanningRowsByStatus,
} from "@/lib/pre-despacho-stats"
import {
  matchesPurchaseStatusFilter,
  type PurchaseInvoiceStatusFilter,
  type PurchaseInvoiceStatusFields,
} from "@/lib/purchase-invoice-status"
import {
  buildClusterLabelByDocumentId,
  buildRouteStubsFromAssignments,
  normMunicipality,
} from "@/lib/distribuidora-logistics"
import {
  createPlanSessionId,
  writePlanificacionPayload,
  type PlanificacionStoredOrder,
} from "@/lib/planificacion-despacho-storage"
import { toast } from "@/hooks/use-toast"
import {
  isWidePreDespachoRange,
  PRE_DESPACHO_PAGE_LIMIT,
  PRE_DESPACHO_TIMEOUT_MESSAGE,
  PRE_DESPACHO_WIDE_RANGE_HINT,
  rangeSpanDays,
} from "@/lib/pre-despacho-range"
import {
  mergeTruckAssignmentsForRows,
  readPreDespachoTruckAssignments,
  writePreDespachoTruckAssignments,
} from "@/lib/pre-despacho-truck-storage"

function localIsoDate(d = new Date()): string {
  const y = d.getFullYear()
  const m = String(d.getMonth() + 1).padStart(2, "0")
  const day = String(d.getDate()).padStart(2, "0")
  return `${y}-${m}-${day}`
}

const clp = new Intl.NumberFormat("es-CL", {
  style: "currency",
  currency: "CLP",
  maximumFractionDigits: 0,
})

function formatClp(n: number): string {
  return clp.format(Number.isFinite(n) ? n : 0)
}

/** Valor sentinela en `<select>` nativo para “sin camión”. */
const TRUCK_UNSET = "__unset__"

const LAST_GROUP_TRUCK_STORAGE_KEY = "distribuidora_last_group_truck_id"

type PlanningSortKey = "oc" | "municipality" | "amount" | "weight"

function dayFiltersEqual(a: string[], b: string[]): boolean {
  if (a.length !== b.length) return false
  const sa = [...a].sort().join(",")
  const sb = [...b].sort().join(",")
  return sa === sb
}

function dayFiltersParam(filters: string[]): string | undefined {
  return filters.length ? filters.join(",") : undefined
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

function dispatchPrepLoadErrorMessage(e: unknown): string {
  if (!(e instanceof Error)) return PRE_DESPACHO_TIMEOUT_MESSAGE
  const m = e.message.toLowerCase()
  if (
    m.includes("tardó demasiado") ||
    m.includes("cancelada") ||
    m.includes("timeout") ||
    m.includes("socket hang up") ||
    m.includes("econnreset") ||
    m.includes("failed to fetch") ||
    m.includes("network")
  ) {
    return PRE_DESPACHO_TIMEOUT_MESSAGE
  }
  return e.message || PRE_DESPACHO_TIMEOUT_MESSAGE
}

export default function DistribuidoraOrdersPage() {
  const router = useRouter()
  const todayIso = localIsoDate()
  const [draftDateFrom, setDraftDateFrom] = useState(todayIso)
  const [draftDateTo, setDraftDateTo] = useState(todayIso)
  const [draftOnlyNotInvoiced, setDraftOnlyNotInvoiced] = useState(true)
  const [draftEstadoResumen, setDraftEstadoResumen] =
    useState<PurchaseInvoiceStatusFilter>("pending")
  const [draftDayFilters, setDraftDayFilters] = useState<string[]>([])

  const [appliedDateFrom, setAppliedDateFrom] = useState(todayIso)
  const [appliedDateTo, setAppliedDateTo] = useState(todayIso)
  const [appliedOnlyNotInvoiced, setAppliedOnlyNotInvoiced] = useState(true)
  const [appliedEstadoResumen, setAppliedEstadoResumen] =
    useState<PurchaseInvoiceStatusFilter>("pending")
  const [appliedDayFilters, setAppliedDayFilters] = useState<string[]>([])

  const [draftSearch, setDraftSearch] = useState("")
  const [appliedSearch, setAppliedSearch] = useState("")
  const searchDebounceRef = useRef<ReturnType<typeof setTimeout> | null>(null)

  const [observationTexts, setObservationTexts] = useState<string[]>([])
  const [planningRows, setPlanningRows] = useState<DistribuidoraDispatchPrepPlanningRow[]>([])
  const [planningHasMore, setPlanningHasMore] = useState(false)
  const [rangeWarning, setRangeWarning] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)
  const [loadingPhase, setLoadingPhase] =
    useState<PreDespachoLoadingPhase>("consulting-orders")
  const [loadingMore, setLoadingMore] = useState(false)
  const [loadingSync, setLoadingSync] = useState(false)
  const [hasSearched, setHasSearched] = useState(false)
  const [wideRangeConfirmOpen, setWideRangeConfirmOpen] = useState(false)
  const searchAbortRef = useRef<AbortController | null>(null)
  const [lastOrdersLoadAt, setLastOrdersLoadAt] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [showingStaleCache, setShowingStaleCache] = useState(false)
  const planningAutoRetryRef = useRef(false)
  const [trucks, setTrucks] = useState<DistribuidoraTruck[]>([])
  const [trucksError, setTrucksError] = useState<string | null>(null)
  const [reviewOrders, setReviewOrders] = useState<PlanificacionStoredOrder[] | null>(null)
  const [planificacionFeedback, setPlanificacionFeedback] = useState<string | null>(null)

  const [weightSheetOpen, setWeightSheetOpen] = useState(false)
  const [weightSheetRow, setWeightSheetRow] =
    useState<DistribuidoraDispatchPrepPlanningRow | null>(null)
  const [weightSheetMode, setWeightSheetMode] =
    useState<PreDespachoWeightSheetMode>("incomplete")

  const [detailOpen, setDetailOpen] = useState(false)
  const [detailRow, setDetailRow] =
    useState<DistribuidoraDispatchPrepMunicipalityRow | null>(null)

  const [planningSortBy, setPlanningSortBy] = useState<PlanningSortKey>("oc")
  const [groupByMunicipality, setGroupByMunicipality] = useState(false)
  const [truckIdByDoc, setTruckIdByDoc] = useState<Record<number, number | null>>({})
  const [previousAssignments, setPreviousAssignments] = useState<TruckAssignments | null>(null)
  const [loadFilter, setLoadFilter] = useState<LoadFilter>("all")
  const [city, setCity] = useState("")
  const [deliveryDay, setDeliveryDay] = useState("")
  const [selection, setSelection] = useState<Set<number>>(new Set())
  const [bulkTruckSuggest, setBulkTruckSuggest] = useState<{
    municipality: string
    truckId: number
    ids: number[]
  } | null>(null)
  const [lastSuggestedGroupTruckId, setLastSuggestedGroupTruckId] = useState<
    number | null
  >(null)

  useEffect(() => {
    if (typeof window === "undefined") return
    try {
      const raw = sessionStorage.getItem(LAST_GROUP_TRUCK_STORAGE_KEY)
      const n = raw != null ? Number.parseInt(raw, 10) : NaN
      if (Number.isFinite(n) && n > 0) setLastSuggestedGroupTruckId(n)
    } catch {
      /* ignore */
    }
  }, [])

  useEffect(() => {
    if (
      lastSuggestedGroupTruckId != null &&
      !trucks.some((t) => t.id === lastSuggestedGroupTruckId)
    ) {
      setLastSuggestedGroupTruckId(null)
    }
  }, [trucks, lastSuggestedGroupTruckId])

  useEffect(() => {
    const ac = new AbortController()
    ;(async () => {
      setTrucksError(null)
      try {
        const res = await getDistribuidoraTrucks({ signal: ac.signal })
        setTrucks(Array.isArray(res.items) ? res.items : [])
      } catch (e: unknown) {
        if (e instanceof Error && e.name === "AbortError") return
        setTrucks([])
        setTrucksError(e instanceof Error ? e.message : "No se pudieron cargar los camiones")
      }
    })()
    return () => ac.abort()
  }, [])

  const draftRangeDays = useMemo(
    () => rangeSpanDays(draftDateFrom, draftDateTo),
    [draftDateFrom, draftDateTo],
  )
  const draftIsWide = draftRangeDays > 7

  const hasPendingChanges = useMemo(
    () =>
      draftDateFrom !== appliedDateFrom ||
      draftDateTo !== appliedDateTo ||
      draftOnlyNotInvoiced !== appliedOnlyNotInvoiced ||
      draftEstadoResumen !== appliedEstadoResumen ||
      !dayFiltersEqual(draftDayFilters, appliedDayFilters),
    [
      draftDateFrom,
      draftDateTo,
      draftOnlyNotInvoiced,
      draftEstadoResumen,
      draftDayFilters,
      appliedDateFrom,
      appliedDateTo,
      appliedOnlyNotInvoiced,
      appliedEstadoResumen,
      appliedDayFilters,
    ],
  )

  const loadPlanningRows = useCallback(
    async (opts: {
      signal?: AbortSignal
      append?: boolean
      offset?: number
      dateFrom: string
      dateTo: string
      onlyNotInvoiced: boolean
      dayFilters: string[]
      search?: string
    }) => {
      const append = opts.append === true
      const offset = opts.offset ?? 0
      const dayParam = dayFiltersParam(opts.dayFilters)
      const searchTerm = (opts.search ?? "").trim()
      const plan = await getDistribuidoraDispatchPrepPlanningRows({
        emission_date_from: opts.dateFrom,
        emission_date_to: opts.dateTo,
        only_not_invoiced: opts.onlyNotInvoiced,
        day_filter: dayParam,
        search: searchTerm || undefined,
        limit: PRE_DESPACHO_PAGE_LIMIT,
        offset,
        signal: opts.signal,
      })
      const newItems = Array.isArray(plan.items) ? plan.items : []
      opts.signal?.throwIfAborted()
      if (!append) {
        setPreviousAssignments(null)
        setSelection(new Set())
        setLoadFilter("all")
        setCity("")
        setDeliveryDay("")
        setPlanificacionFeedback(null)
      }
      setPlanningRows((prev) => (append ? [...prev, ...newItems] : newItems))
      const docIds = newItems.map((r) => r.document_id)
      setTruckIdByDoc((prev) => {
        const merged = mergeTruckAssignmentsForRows(
          opts.dateFrom,
          opts.dateTo,
          docIds,
          append ? prev : readPreDespachoTruckAssignments(opts.dateFrom, opts.dateTo),
        )
        writePreDespachoTruckAssignments(opts.dateFrom, opts.dateTo, merged)
        return merged
      })
      setPlanningHasMore(Boolean(plan.has_more))
      setRangeWarning(plan.warning ?? null)
      return plan
    },
    [],
  )

  const loadObservaciones = useCallback(
    async (opts: {
      signal?: AbortSignal
      dateFrom: string
      dateTo: string
      onlyNotInvoiced: boolean
      dayFilters: string[]
    }) => {
      const dayParam = dayFiltersParam(opts.dayFilters)
      const obs = await getDistribuidoraDispatchPrepObservaciones({
        emission_date_from: opts.dateFrom,
        emission_date_to: opts.dateTo,
        only_not_invoiced: opts.onlyNotInvoiced,
        day_filter: dayParam,
        limit: PRE_DESPACHO_PAGE_LIMIT,
        offset: 0,
        signal: opts.signal,
      })
      setObservationTexts(Array.isArray(obs.items) ? obs.items : [])
      return obs
    },
    [],
  )

  /** Resumen por comuna / KPI tabla: solo estado aplicado (sin API). */
  const applyLocalResumenFilters = useCallback(
    (estado: PurchaseInvoiceStatusFilter) => {
      setAppliedEstadoResumen(estado)
    },
    [],
  )

  const yieldResumenPhase = useCallback(() => {
    setLoadingPhase("communal-summary")
    return new Promise<void>((resolve) => {
      requestAnimationFrame(() => requestAnimationFrame(() => resolve()))
    })
  }, [])

  type PreDespachoApiOpts = {
    signal?: AbortSignal
    dateFrom: string
    dateTo: string
    onlyNotInvoiced: boolean
    dayFilters: string[]
    search?: string
    offset?: number
  }

  const fetchPreDespachoBundle = useCallback(
    async (apiOpts: PreDespachoApiOpts) => {
      setLoadingPhase("consulting-orders")
      const plan = await loadPlanningRows({
        ...apiOpts,
        offset: apiOpts.offset ?? 0,
        search: apiOpts.search ?? appliedSearch,
      })
      setLoadingPhase("analyzing-billing")
      await new Promise<void>((resolve) => {
        window.setTimeout(resolve, 150)
      })
      setLoadingPhase("generating-observations")
      const obs = await loadObservaciones(apiOpts)
      await yieldResumenPhase()
      return { plan, obs }
    },
    [loadPlanningRows, loadObservaciones, yieldResumenPhase, appliedSearch],
  )

  const loadDispatchPrepFromServer = useCallback(
    async (opts?: {
      signal?: AbortSignal
      append?: boolean
      offset?: number
      isAutoRetry?: boolean
    }) => {
      const append = opts?.append === true
      const offset = opts?.offset ?? 0
      if (append) setLoadingMore(true)
      else {
        setLoading(true)
        setError(null)
      }
      try {
        const apiOpts: PreDespachoApiOpts = {
          signal: opts?.signal,
          dateFrom: appliedDateFrom,
          dateTo: appliedDateTo,
          onlyNotInvoiced: appliedOnlyNotInvoiced,
          dayFilters: appliedDayFilters,
          search: appliedSearch,
        }
        if (!append) {
          const { plan, obs } = await fetchPreDespachoBundle(apiOpts)
          setRangeWarning(plan.warning ?? obs.warning ?? null)
          setShowingStaleCache(false)
          planningAutoRetryRef.current = false
          setLastOrdersLoadAt(
            new Date().toLocaleString("es-CL", {
              dateStyle: "short",
              timeStyle: "medium",
            }),
          )
        } else {
          setLoadingPhase("consulting-orders")
          await loadPlanningRows({ ...apiOpts, append: true, offset })
        }
      } catch (e: unknown) {
        if (e instanceof Error && e.name === "AbortError") return
        const msg = dispatchPrepLoadErrorMessage(e)
        const canAutoRetry =
          !append && !opts?.isAutoRetry && !planningAutoRetryRef.current
        if (canAutoRetry) {
          planningAutoRetryRef.current = true
          await new Promise((r) => window.setTimeout(r, 600))
          return loadDispatchPrepFromServer({ ...opts, isAutoRetry: true })
        }
        setError(msg)
        if (!append && planningRows.length > 0) {
          setShowingStaleCache(true)
        }
      } finally {
        if (append) setLoadingMore(false)
        else setLoading(false)
      }
    },
    [
      appliedDateFrom,
      appliedDateTo,
      appliedOnlyNotInvoiced,
      appliedDayFilters,
      appliedSearch,
      fetchPreDespachoBundle,
      loadPlanningRows,
      planningRows.length,
    ],
  )

  const executeSearch = useCallback(async () => {
    searchAbortRef.current?.abort()
    const ac = new AbortController()
    searchAbortRef.current = ac

    const nextFrom = draftDateFrom
    const nextTo = draftDateTo
    const nextOnly = draftOnlyNotInvoiced
    const nextDays = [...draftDayFilters]
    const nextEstado = draftEstadoResumen
    const needsApi =
      !hasSearched || showingStaleCache || error != null || draftSearch.trim() !== appliedSearch ||
      nextFrom !== appliedDateFrom ||
      nextTo !== appliedDateTo ||
      nextOnly !== appliedOnlyNotInvoiced ||
      !dayFiltersEqual(nextDays, appliedDayFilters)

    setAppliedDateFrom(nextFrom)
    setAppliedDateTo(nextTo)
    setAppliedOnlyNotInvoiced(nextOnly)
    setAppliedDayFilters(nextDays)
    applyLocalResumenFilters(nextEstado)
    setHasSearched(true)

    if (!needsApi) {
      setLoading(true)
      setError(null)
      try {
        await yieldResumenPhase()
      } finally {
        setLoading(false)
      }
      return
    }

    setPlanningHasMore(false)
    setLoading(true)
    setError(null)
    const searchTerm = draftSearch.trim()
    setAppliedSearch(searchTerm)
    try {
      const apiOpts: PreDespachoApiOpts = {
        signal: ac.signal,
        dateFrom: nextFrom,
        dateTo: nextTo,
        onlyNotInvoiced: nextOnly,
        dayFilters: nextDays,
        search: searchTerm,
      }
      const { plan, obs } = await fetchPreDespachoBundle(apiOpts)
      setRangeWarning(plan.warning ?? obs.warning ?? null)
      setShowingStaleCache(false)
      planningAutoRetryRef.current = false
      setLastOrdersLoadAt(
        new Date().toLocaleString("es-CL", {
          dateStyle: "short",
          timeStyle: "medium",
        }),
      )
    } catch (e: unknown) {
      if (e instanceof Error && e.name === "AbortError") return
      setError(dispatchPrepLoadErrorMessage(e))
      if (planningRows.length > 0) setShowingStaleCache(true)
    } finally {
      if (!ac.signal.aborted) setLoading(false)
    }
  }, [
    draftDateFrom,
    draftDateTo,
    draftOnlyNotInvoiced,
    draftDayFilters,
    draftEstadoResumen,
    draftSearch,
    appliedSearch,
    showingStaleCache,
    error,
    hasSearched,
    appliedDateFrom,
    appliedDateTo,
    appliedOnlyNotInvoiced,
    appliedDayFilters,
    applyLocalResumenFilters,
    fetchPreDespachoBundle,
    yieldResumenPhase,
    planningRows.length,
  ])

  const onBuscar = useCallback(() => {
    if (searchDebounceRef.current) clearTimeout(searchDebounceRef.current)
    if (isWidePreDespachoRange(draftDateFrom, draftDateTo)) {
      setWideRangeConfirmOpen(true)
      return
    }
    void executeSearch()
  }, [draftDateFrom, draftDateTo, executeSearch])

  const loadMorePlanning = useCallback(() => {
    void loadDispatchPrepFromServer({ append: true, offset: planningRows.length })
  }, [loadDispatchPrepFromServer, planningRows.length])

  const runBackendSearch = useCallback(
    (term: string) => {
      const next = term.trim()
      setAppliedSearch(next)
      setPlanningHasMore(false)
      if (!hasSearched) return
      searchAbortRef.current?.abort()
      const ac = new AbortController()
      searchAbortRef.current = ac
      setLoading(true)
      setError(null)
      void (async () => {
        try {
          await fetchPreDespachoBundle({
            signal: ac.signal,
            dateFrom: appliedDateFrom,
            dateTo: appliedDateTo,
            onlyNotInvoiced: appliedOnlyNotInvoiced,
            dayFilters: appliedDayFilters,
            search: next,
            offset: 0,
          })
          setShowingStaleCache(false)
          planningAutoRetryRef.current = false
          setLastOrdersLoadAt(
            new Date().toLocaleString("es-CL", {
              dateStyle: "short",
              timeStyle: "medium",
            }),
          )
        } catch (e: unknown) {
          if (e instanceof Error && e.name === "AbortError") return
          setError(dispatchPrepLoadErrorMessage(e))
          if (planningRows.length > 0) setShowingStaleCache(true)
        } finally {
          if (!ac.signal.aborted) setLoading(false)
        }
      })()
    },
    [
      hasSearched,
      fetchPreDespachoBundle,
      appliedDateFrom,
      appliedDateTo,
      appliedOnlyNotInvoiced,
      appliedDayFilters,
      planningRows.length,
    ],
  )

  const clearBackendSearch = useCallback(() => {
    if (searchDebounceRef.current) {
      clearTimeout(searchDebounceRef.current)
      searchDebounceRef.current = null
    }
    setDraftSearch("")
    runBackendSearch("")
  }, [runBackendSearch])

  useEffect(() => {
    if (!hasSearched) return
    if (searchDebounceRef.current) clearTimeout(searchDebounceRef.current)
    searchDebounceRef.current = setTimeout(() => {
      const next = draftSearch.trim()
      if (next === appliedSearch.trim()) return
      runBackendSearch(next)
    }, 350)
    return () => {
      if (searchDebounceRef.current) clearTimeout(searchDebounceRef.current)
    }
  }, [draftSearch, hasSearched, appliedSearch, runBackendSearch])

  const onSyncOrdersFromBsale = useCallback(async () => {
    const ac = new AbortController()
    setLoadingSync(true)
    try {
      const r = await postDistribuidoraSyncOrders({ signal: ac.signal })
      if (!r.ok) {
        toast({
          title: "No se pudo sincronizar",
          description: r.error ?? "Error desconocido",
          variant: "destructive",
        })
        return
      }
      await waitDistribuidoraTypedSyncComplete({
        branch: "orders",
        baselineLastRun: null,
        signal: ac.signal,
      })
      setHasSearched(true)
      await loadDispatchPrepFromServer({ signal: ac.signal })
      toast({
        title: "Órdenes actualizadas",
        description:
          r.message ??
          "Sync en servidor completado. Resumen, observaciones y tabla recargados.",
      })
    } catch (e: unknown) {
      if (e instanceof Error && e.name === "AbortError") return
      toast({
        title: "Error al sincronizar",
        description: e instanceof Error ? e.message : "Error desconocido",
        variant: "destructive",
      })
    } finally {
      setLoadingSync(false)
    }
  }, [loadDispatchPrepFromServer])

  const safePlanningRows = useMemo(
    () => (Array.isArray(planningRows) ? planningRows : []),
    [planningRows],
  )

  const tagStats = useMemo(
    () => aggregateObservationTags(observationTexts ?? []),
    [observationTexts],
  )

  const onChipClick = useCallback((tag: string) => {
    const token = weekdayTokenFromTagLabel(tag)
    if (!token) return
    setDraftDayFilters((prev) =>
      prev.includes(token) ? prev.filter((t) => t !== token) : [...prev, token],
    )
  }, [])

  const clearDayFilters = useCallback(() => {
    setDraftDayFilters([])
  }, [])

  const resumenRows = useMemo(
    () =>
      aggregateDispatchPrepByMunicipality(safePlanningRows, appliedEstadoResumen),
    [safePlanningRows, appliedEstadoResumen],
  )

  const kpis = useMemo(
    () => computeResumenKpis(resumenRows ?? []),
    [resumenRows],
  )

  const board = useMemo(
    () => buildLoadBoard(safePlanningRows, trucks, truckIdByDoc),
    [safePlanningRows, trucks, truckIdByDoc],
  )

  const changeStatus = (status: PurchaseInvoiceStatusFilter) => {
    setDraftEstadoResumen(status)
    setAppliedEstadoResumen(status)
    setSelection(new Set())
  }

  const changeLoadFilter = (filter: LoadFilter) => {
    setLoadFilter(filter)
    setCity("")
    setDeliveryDay("")
    changeStatus("all")
  }

  const statusFilterCounts = useMemo((): Record<
    PurchaseInvoiceStatusFilter,
    number
  > => {
    const counts: Record<PurchaseInvoiceStatusFilter, number> = {
      all: safePlanningRows.length,
      pending: 0,
      probable: 0,
      confirmed: 0,
    }
    for (const r of safePlanningRows) {
      if (
        matchesPurchaseStatusFilter(r as PurchaseInvoiceStatusFields, "pending")
      ) {
        counts.pending += 1
      } else if (
        matchesPurchaseStatusFilter(r as PurchaseInvoiceStatusFields, "probable")
      ) {
        counts.probable += 1
      } else if (
        matchesPurchaseStatusFilter(
          r as PurchaseInvoiceStatusFields,
          "confirmed",
        )
      ) {
        counts.confirmed += 1
      }
    }
    return counts
  }, [safePlanningRows])

  const filteredPlanningRows = useMemo(
    () => filterPlanningRowsByStatus(safePlanningRows, appliedEstadoResumen).filter(row =>
      matchesLoad(row, loadFilter, board, truckIdByDoc) &&
      (!city || normMunicipality(row.municipality) === city) &&
      (!deliveryDay || formatPreDespachoDeliveryDay(row) === deliveryDay)),
    [safePlanningRows, appliedEstadoResumen, board, loadFilter, truckIdByDoc, city, deliveryDay],
  )
  // El lote solo puede modificar OC visibles, incluso si un peso cambia con la selección abierta.
  const selectedIds = useMemo(
    () => new Set(filteredPlanningRows.filter(r => selection.has(r.document_id)).map(r => r.document_id)),
    [filteredPlanningRows, selection],
  )
  const dataStale = showingStaleCache || Boolean(error) || appliedSearch !== draftSearch.trim()
  const filterActive = city || deliveryDay || loadFilter !== "all" || appliedEstadoResumen !== "all"
  const cityOptions = useMemo(() => Array.from(new Set(safePlanningRows.map(row =>
    normMunicipality(row.municipality)))).sort((a, b) => a.localeCompare(b, "es")), [safePlanningRows])
  const dayOptions = useMemo(() => Array.from(new Set(safePlanningRows.map(formatPreDespachoDeliveryDay))), [safePlanningRows])

  const validTruckIdSet = useMemo(
    () => new Set(trucks.map((t) => t.id)),
    [trucks],
  )

  const sortedPlanningRows = useMemo(() => {
    const list = [...filteredPlanningRows]
    if (planningSortBy === "oc") {
      list.sort((a, b) => {
        const na = Number(a.oc)
        const nb = Number(b.oc)
        const fa = Number.isFinite(na) ? na : -Infinity
        const fb = Number.isFinite(nb) ? nb : -Infinity
        if (fb !== fa) return fb - fa
        return b.document_id - a.document_id
      })
    } else if (planningSortBy === "municipality") {
      list.sort((a, b) =>
        normMunicipality(a.municipality).localeCompare(
          normMunicipality(b.municipality),
          "es",
        ),
      )
    } else if (planningSortBy === "weight") {
      const weights = new Map(list.map(row => {
        const w = summarizeGroupWeights([row])
        return [row.document_id, w.unavailableCount ? -1 : w.knownKg] as const
      }))
      list.sort((a, b) => (weights.get(b.document_id) ?? -1) - (weights.get(a.document_id) ?? -1))
    } else {
      list.sort((a, b) => {
        const ma = Number(a.total_amount)
        const mb = Number(b.total_amount)
        const fa = Number.isFinite(ma) ? ma : -Infinity
        const fb = Number.isFinite(mb) ? mb : -Infinity
        return fb - fa
      })
    }
    return list
  }, [filteredPlanningRows, planningSortBy])

  const clusterByDoc = useMemo(
    () => buildClusterLabelByDocumentId(sortedPlanningRows),
    [sortedPlanningRows],
  )

  const routeStubsPreview = useMemo(
    () =>
      buildRouteStubsFromAssignments({
        truckIdByDoc,
        rows: sortedPlanningRows,
        validTruckIds: validTruckIdSet,
      }),
    [truckIdByDoc, sortedPlanningRows, validTruckIdSet],
  )

  const groupedBlocks = useMemo(() => {
    type Block = {
      key: string
      rows: DistribuidoraDispatchPrepPlanningRow[]
      total: number
    }
    if (!groupByMunicipality) {
      const total = sortedPlanningRows.reduce(
        (s, r) => s + Number(r.total_amount ?? 0),
        0,
      )
      const single: Block = { key: "_all", rows: sortedPlanningRows, total }
      return [single]
    }
    const map = new Map<string, DistribuidoraDispatchPrepPlanningRow[]>()
    for (const r of sortedPlanningRows) {
      const k = normMunicipality(r.municipality)
      if (!map.has(k)) map.set(k, [])
      map.get(k)!.push(r)
    }
    const keys = [...map.keys()].sort((a, b) => a.localeCompare(b, "es"))
    return keys.map((key) => {
      const gr = map.get(key)!
      const total = gr.reduce((s, r) => s + Number(r.total_amount ?? 0), 0)
      return { key, rows: gr, total }
    })
  }, [sortedPlanningRows, groupByMunicipality])

  const canPassToPlanificacion = !dataStale && board.assigned.count > 0 && !hasPendingChanges

  const onPassToPlanificacion = useCallback(() => {
    setPlanificacionFeedback(null)
    if (trucks.length === 0) {
      setPlanificacionFeedback("⚠️ No hay camiones disponibles.")
      return
    }
    const byTruck: Record<number, number> = {}
    const stored: PlanificacionStoredOrder[] = []
    const labels = trucks.map(distribuidoraTruckCapacityLabel)
    const seen = new Set<number>()

    for (const r of safePlanningRows) {
      const tid = truckIdByDoc[r.document_id]
      const truck =
        tid != null ? trucks.find((t) => t.id === tid) : undefined
      if (!isValidTruckId(tid, trucks) || !truck) continue
      if (seen.has(r.document_id)) {
        setPlanificacionFeedback("Hay una OC repetida. Recarga la vista antes de continuar.")
        return
      }
      seen.add(r.document_id)
      const geo = rowHasGeo(r)
      const idx = (byTruck[tid] = (byTruck[tid] ?? 0) + 1)
      const label = distribuidoraTruckCapacityLabel(truck)
      // ORS agrupa por etiqueta. Separar camiones del mismo modelo y capacidad.
      const camion = labels.indexOf(label) === labels.lastIndexOf(label)
        ? label : label + " · " + (truck.plate || "#" + tid)
      stored.push({
        document_id: r.document_id,
        client_id: r.client_id ?? null,
        lat: geo ? Number(r.lat) : null,
        lng: geo ? Number(r.lng) : null,
        has_georef: geo,
        truck_id: tid,
        camion,
        oc: r.oc ?? null,
        nombre_fantasia: r.nombre_fantasia ?? null,
        total_amount: r.total_amount != null ? Number(r.total_amount) : null,
        weight_kg: r.weight_kg != null ? Number(r.weight_kg) : null,
        peso_total_kg: r.peso_total_kg,
        weight: r.weight,
        porcentaje_cobertura_peso: r.porcentaje_cobertura_peso,
        productos_sin_peso: r.productos_sin_peso,
        stop_index: idx,
        municipality: r.municipality ?? null,
        direccion: r.direccion ?? null,
        observaciones: r.observaciones ?? null,
        dia_entrega_label: r.dia_entrega_label ?? null,
        dia_entrega_detectado: r.dia_entrega_detectado ?? null,
      })
    }

    if (stored.length === 0) {
      setPlanificacionFeedback("Asigne al menos un camión a una orden para continuar")
      return
    }

    setReviewOrders(stored)
  }, [trucks, safePlanningRows, truckIdByDoc])

  const trucksOrderedForGroupMenu = useMemo(() => {
    const list = [...trucks]
    const pref = lastSuggestedGroupTruckId
    if (pref != null) {
      const ix = list.findIndex((t) => t.id === pref)
      if (ix > 0) {
        const [sel] = list.splice(ix, 1)
        list.unshift(sel)
      }
    }
    return list
  }, [trucks, lastSuggestedGroupTruckId])

  function saveAssignments(next: TruckAssignments, undo = false) {
    try {
      writePreDespachoTruckAssignments(appliedDateFrom, appliedDateTo, next)
    } catch {
      toast({ title: "No se pudieron guardar las asignaciones en esta pestaña.", variant: "destructive" })
      return false
    }
    setPreviousAssignments(undo ? null : truckIdByDoc)
    setTruckIdByDoc(next)
    setSelection(new Set())
    setPlanificacionFeedback(null)
    return true
  }

  function assignOrders(ids: Iterable<number>, truckId: number | null) {
    if (dataStale || (truckId != null && !validTruckIdSet.has(truckId))) return false
    const next = { ...truckIdByDoc }
    for (const id of ids) next[id] = truckId
    return saveAssignments(next)
  }

  function assignTruckToGroupWithChoice(
    municipalityLabel: string, truckId: number, groupRows: DistribuidoraDispatchPrepPlanningRow[],
  ) {
    if (!assignOrders(groupRows.map(r => r.document_id), truckId)) return
    try {
      sessionStorage.setItem(LAST_GROUP_TRUCK_STORAGE_KEY, String(truckId))
    } catch { /* Preferencia opcional. */ }
    setLastSuggestedGroupTruckId(truckId)
    toast({ title: groupRows.length + " OC de " + municipalityLabel + " asignadas al camión" })
  }

  function confirmBulkTruckSuggest() {
    if (bulkTruckSuggest) assignOrders(bulkTruckSuggest.ids, bulkTruckSuggest.truckId)
    setBulkTruckSuggest(null)
  }

  function onPlanningTruckChange(row: DistribuidoraDispatchPrepPlanningRow, raw: string) {
    const truckId = raw === TRUCK_UNSET ? null : Number(raw)
    if (!assignOrders([row.document_id], truckId) || truckId == null || !rowHasGeo(row)) return
    const municipality = normMunicipality(row.municipality)
    const ids = sortedPlanningRows.filter(other =>
      other.document_id !== row.document_id && rowHasGeo(other) &&
      normMunicipality(other.municipality) === municipality &&
      board.unassigned.has(other.document_id)).map(other => other.document_id)
    if (ids.length) setBulkTruckSuggest({ municipality, truckId, ids })
  }

  const handleOpenWeightSheet = useCallback(
    (row: DistribuidoraDispatchPrepPlanningRow, mode: PreDespachoWeightSheetMode) => {
      setWeightSheetRow(row)
      setWeightSheetMode(mode)
      setWeightSheetOpen(true)
    },
    [],
  )

  const handleWeightRowUpdated = useCallback(
    (documentId: number, patch: Partial<DistribuidoraDispatchPrepPlanningRow>) => {
      setPlanningRows((prev) =>
        prev.map((r) => (r.document_id === documentId ? { ...r, ...patch } : r)),
      )
      setWeightSheetRow((prev) =>
        prev?.document_id === documentId ? { ...prev, ...patch } : prev,
      )
    },
    [],
  )

  useEffect(() => {
    return subscribeOrderWeightUpdated(({ documentId, patch }) => {
      handleWeightRowUpdated(documentId, patch)
    })
  }, [handleWeightRowUpdated])

  const openDetail = useCallback((r: DistribuidoraDispatchPrepMunicipalityRow) => {
    setDetailRow(r)
    setDetailOpen(true)
  }, [])

  const onRefreshData = useCallback(() => {
    if (!hasSearched) {
      void onBuscar()
      return
    }
    void loadDispatchPrepFromServer()
  }, [hasSearched, onBuscar, loadDispatchPrepFromServer])

  return (
    <div className="relative flex w-full min-w-0 flex-col gap-3 pb-10">
      {loading || loadingSync || loadingMore ? (
        <PreDespachoLoadingOverlay
          phase={
            loadingSync
              ? "syncing-bsale"
              : loadingMore
                ? "consulting-orders"
                : loadingPhase
          }
        />
      ) : null}
      <header className="flex flex-wrap items-center justify-between gap-3 pb-1">
        <div>
          <div className="flex items-center gap-2">
            <h1 className="text-2xl font-semibold tracking-tight text-lq-ink sm:text-[28px]">Pre-despacho OC</h1>
            <span className="rounded-md border border-primary/20 bg-primary/10 px-2 py-0.5 text-xs font-bold text-primary">2.0</span>
          </div>
          <p className="mt-1 text-xs text-lq-muted">
            {lastOrdersLoadAt ? "Última consulta · " + lastOrdersLoadAt : "Consulta las órdenes por fecha de emisión para armar los camiones."}
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button
            type="button"
            variant="outline"
            className="h-11 gap-2 sm:h-9"
            disabled={loading}
            onClick={onRefreshData}
          >
            {loading ? (
              <Loader2 className="size-4 animate-spin" aria-hidden />
            ) : (
              <RefreshCw className="size-4" aria-hidden />
            )}
            Actualizar
          </Button>
          <Button
            type="button"
            variant="outline"
            className="h-11 gap-2 sm:h-9"
            disabled={loading || loadingSync}
            onClick={() => void onSyncOrdersFromBsale()}
          >
            {loadingSync ? (
              <Loader2 className="size-4 animate-spin" aria-hidden />
            ) : (
              <RefreshCw className="size-4" aria-hidden />
            )}
            Sincronizar Bsale
          </Button>
        </div>
      </header>

      {error ? (
        <Alert variant="destructive">
          <AlertTitle>No fue posible cargar la planificación.</AlertTitle>
          <AlertDescription>
            <p>{error}</p>
            {showingStaleCache && safePlanningRows.length > 0 ? (
              <span className="mt-2 block text-sm">
                Mostrando última información disponible ({safePlanningRows.length}{" "}
                órdenes).
              </span>
            ) : safePlanningRows.length > 0 ? (
              <span className="mt-2 block text-sm">
                Se mantienen las últimas {safePlanningRows.length} órdenes cargadas.
              </span>
            ) : null}
            <div className="mt-3 flex flex-wrap gap-2">
              <Button
                type="button"
                size="sm"
                variant="outline"
                disabled={loading}
                onClick={() => {
                  planningAutoRetryRef.current = false
                  void loadDispatchPrepFromServer()
                }}
              >
                Reintentar
              </Button>
              <Button
                type="button"
                size="sm"
                variant="secondary"
                onClick={() => window.location.reload()}
              >
                Recargar página
              </Button>
            </div>
          </AlertDescription>
        </Alert>
      ) : null}

      {rangeWarning ? (
        <Alert>
          <AlertTitle>Rango amplio</AlertTitle>
          <AlertDescription>{rangeWarning}</AlertDescription>
        </Alert>
      ) : null}

      <section className="rounded-xl border border-lq-line bg-lq-surface p-3.5 shadow-lq-xs">
        {hasPendingChanges ? (
          <p className="mb-3 flex items-center gap-2 text-sm font-medium text-amber-700 dark:text-amber-400">
            <span aria-hidden>⚠</span>
            Pulsa Buscar para aplicar los cambios y actualizar la carga.
          </p>
        ) : null}
        {draftIsWide ? (
          <Alert className="mb-4 border-amber-500/40 bg-amber-500/5">
            <AlertTitle>Rango amplio</AlertTitle>
            <AlertDescription>{PRE_DESPACHO_WIDE_RANGE_HINT}</AlertDescription>
          </Alert>
        ) : null}
        <div className="flex flex-wrap items-end gap-3">
          <div className="grid w-full min-w-0 grid-cols-2 gap-2 sm:w-auto sm:flex-1 sm:basis-[17rem] lg:max-w-[21rem]">
            <div className="space-y-2">
              <Label htmlFor="prep-from" className="text-[13px]">Emisión desde</Label>
              <Input
                id="prep-from"
                type="date"
                className="h-11 sm:h-9"
                value={draftDateFrom}
                onChange={(e) => setDraftDateFrom(e.target.value)}
                disabled={loading && !loadingMore}
              />
            </div>
            <div className="space-y-2">
              <Label htmlFor="prep-to" className="text-[13px]">Hasta</Label>
              <Input
                id="prep-to"
                type="date"
                className="h-11 sm:h-9"
                value={draftDateTo}
                onChange={(e) => setDraftDateTo(e.target.value)}
                disabled={loading && !loadingMore}
              />
            </div>
          </div>
          <div className="min-w-[min(100%,12rem)] flex-1 space-y-2">
            <Label htmlFor="prep-search" className="text-[13px]">Buscar OC / cliente</Label>
            <div className="flex gap-2">
              <Input
                id="prep-search"
                className="h-11 sm:h-9"
                value={draftSearch}
                onChange={(e) => setDraftSearch(e.target.value)}
                placeholder="Folio exacto o nombre"
                onKeyDown={(e) => { if (e.key === "Enter") onBuscar() }}
                disabled={loading && !loadingMore}
                autoComplete="off"
              />
              {draftSearch.trim() || appliedSearch.trim() ? (
                <Button
                  type="button"
                  variant="outline"
                  className="h-11 shrink-0 sm:h-9"
                  disabled={loading && !loadingMore}
                  onClick={() => clearBackendSearch()}
                >
                  Limpiar
                </Button>
              ) : null}
            </div>
          </div>
          <Button
            type="button"
            className="h-11 shrink-0 gap-2 sm:h-9"
            disabled={loading && !loadingMore}
            onClick={() => onBuscar()}
          >
            <Search className="size-4" aria-hidden />
            Buscar
          </Button>
        </div>
        <div className="mt-3 flex flex-wrap items-center justify-between gap-2">
          <div className="flex min-h-9 items-center gap-2">
            <Switch id="prep-only-open" checked={draftOnlyNotInvoiced}
              onCheckedChange={(v) => setDraftOnlyNotInvoiced(v === true)} disabled={loading} />
            <Label htmlFor="prep-only-open" className="text-[13px]">Solo no facturadas</Label>
          </div>
          <PreDespachoStatusChips value={draftEstadoResumen} onChange={changeStatus}
            counts={statusFilterCounts} disabled={loading} />
        </div>
        {appliedEstadoResumen === "confirmed" && appliedOnlyNotInvoiced ? (
          <p className="mt-2 text-xs text-amber-700 dark:text-amber-400">
            Para consultar facturadas, desactiva «Solo no facturadas» y pulsa Buscar.
          </p>
        ) : null}
      </section>

      {hasSearched ? (
      <details className="rounded-xl border border-lq-line bg-lq-surface text-[13px] shadow-lq-xs">
        <summary className="cursor-pointer px-4 py-3 font-medium">
          Resumen por comuna y observaciones
          <span className="ml-2 inline-block font-normal tabular-nums text-lq-muted">
            {kpis.comunas} comunas · {kpis.pedidos} OC · {formatClp(kpis.ventas)}
            {draftDayFilters.length ? " · " + draftDayFilters.join(", ") : ""}
          </span>
        </summary>
        <div className="px-4 pb-4">
      <div className="grid w-full gap-4 xl:grid-cols-2">
        <section className="min-w-0 space-y-2.5">
          <h2 className="text-xs font-semibold uppercase tracking-wider text-lq-muted">
            Por comuna
          </h2>
          <div className="overflow-x-auto rounded-xl border border-lq-line bg-lq-surface shadow-lq-xs">
            <table className="w-full min-w-[28rem] border-collapse text-sm">
              <thead>
                <tr className="border-b border-lq-line bg-lq-canvas/60 text-left text-xs font-medium uppercase tracking-wide text-lq-muted">
                  <th className="px-4 py-3">Comuna</th>
                  <th className="px-4 py-3 text-right">Clientes únicos</th>
                  <th className="px-4 py-3 text-right">Pedidos</th>
                  <th className="px-4 py-3 text-right">Venta total</th>
                </tr>
              </thead>
              <tbody>
                {resumenRows.length === 0 && !loading ? (
                  <tr>
                    <td
                      colSpan={4}
                      className="px-4 py-10 text-center text-muted-foreground"
                    >
                      {!hasSearched
                        ? "Configure los filtros y pulse Buscar para ver el resumen por comuna."
                        : "Sin datos en el rango seleccionado."}
                    </td>
                  </tr>
                ) : (
                  resumenRows.map((r) => (
                    <tr
                      key={r.municipality}
                      className={cn(
                        "border-t border-border/40 transition-colors",
                        "hover:bg-muted/50",
                      )}
                    >
                      <td className="px-4 py-2.5 font-medium">
                        <button
                          type="button"
                          className="inline-flex min-h-11 items-center rounded text-left underline-offset-2 hover:underline sm:min-h-8"
                          onClick={() => openDetail(r)}
                        >
                          {r.municipality}
                        </button>
                      </td>
                      <td className="px-4 py-2.5 text-right tabular-nums text-muted-foreground">
                        {Number(r.clientes_unicos).toLocaleString("es-CL")}
                      </td>
                      <td className="px-4 py-2.5 text-right tabular-nums text-muted-foreground">
                        {Number(r.pedidos).toLocaleString("es-CL")}
                      </td>
                      <td className="px-4 py-2.5 text-right tabular-nums">
                        {formatClp(Number(r.total_ventas))}
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </section>

        <aside className="space-y-2.5 rounded-xl border border-lq-line bg-lq-surface p-4 shadow-lq-xs">
          <h2 className="text-xs font-semibold uppercase tracking-wider text-lq-muted">
            Observaciones
          </h2>
          <p className="text-[13px] leading-6 text-muted-foreground">
            Elige uno o más días mencionados en las observaciones y pulsa Buscar.
            {draftDayFilters.length > 0 ? (
              <span className="mt-1 flex flex-wrap items-center gap-2 font-medium text-foreground">
                Pendiente:{" "}
                {draftDayFilters.map((d) => (
                  <code key={d} className="text-xs">
                    {d}
                  </code>
                ))}
                <button
                  type="button"
                  className="text-xs font-normal text-primary underline-offset-2 hover:underline"
                  onClick={clearDayFilters}
                >
                  Limpiar filtros
                </button>
              </span>
            ) : appliedDayFilters.length > 0 ? (
              <span className="mt-1 block text-xs text-muted-foreground">
                Aplicado: {appliedDayFilters.join(" o ")}
              </span>
            ) : null}
          </p>
          <div className="flex flex-wrap gap-2">
            {tagStats.length === 0 && !loading ? (
              <span className="text-sm text-muted-foreground">
                Sin menciones de días en observaciones.
              </span>
            ) : (
              tagStats.map(({ tag, count }) => {
                const token = weekdayTokenFromTagLabel(tag)
                const active = token != null && draftDayFilters.includes(token)
                const clickable = token != null
                return (
                  <button
                    key={tag}
                    type="button"
                    disabled={!clickable || loading}
                    onClick={() => onChipClick(tag)}
                    className={cn(
                      "inline-flex min-h-11 items-center rounded-full border px-3 py-1.5 text-xs font-medium shadow-sm transition-colors sm:min-h-9",
                      "focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                      clickable && "cursor-pointer",
                      !clickable && "cursor-default opacity-80",
                      active
                        ? "border-primary bg-primary text-primary-foreground"
                        : "border-border/60 bg-muted/50 text-muted-foreground hover:bg-muted",
                    )}
                  >
                    {tag}{" "}
                    <span
                      className={cn(
                        "ml-1 tabular-nums",
                        active ? "text-primary-foreground/90" : "text-muted-foreground",
                      )}
                    >
                      ({count})
                    </span>
                  </button>
                )
              })
            )}
          </div>
        </aside>
      </div>

        </div>
      </details>
      ) : null}

      <TooltipProvider delayDuration={200}>
        <section
          className="w-full min-w-0 space-y-4 rounded-xl border border-lq-line bg-lq-surface p-4 shadow-lq-xs md:p-5"
          data-route-stubs={routeStubsPreview.length}
        >
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex items-start gap-3">
              <div className="hidden rounded-xl bg-primary/10 p-2.5 text-primary sm:block"><Truck className="size-5" aria-hidden /></div>
              <div>
                <h2 className="text-base font-semibold tracking-tight text-lq-ink">
                  Carga por camión
                  {board.trucks.length ? <span className="ml-2 text-sm font-normal text-lq-muted">· {board.trucks.length} en uso</span> : null}
                </h2>
                <p className="mt-0.5 text-[13px] text-lq-muted" aria-live="polite">
                  {board.assigned.count
                    ? board.assigned.count + " de " + safePlanningRows.length + " OC asignadas · " + formatClp(board.assigned.amount) +
                      (board.assigned.known ? " · " + board.assigned.weight.knownKg.toLocaleString("es-CL", { maximumFractionDigits: 1 }) + " kg conocidos" : " · Peso pendiente")
                    : "Marca varias OC o elige un camión por pedido. Luego asigna chofer y fecha."}
                </p>
              </div>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              {previousAssignments ? (
                <Button variant="outline" type="button" disabled={dataStale} onClick={() => saveAssignments(previousAssignments, true)}>
                  <Undo2 className="size-4" aria-hidden /> Deshacer
                </Button>
              ) : null}
              <Button type="button" className="h-11 sm:h-10"
                disabled={!canPassToPlanificacion || loading || loadingMore || loadingSync || selectedIds.size > 0}
                onClick={onPassToPlanificacion}>
                Pasar a planificación <ArrowRight className="size-4" aria-hidden />
              </Button>
            </div>
          </div>
          {board.outside > 0 ? (
            <Alert className="border-amber-500/40 bg-amber-500/5">
              <AlertTitle>{board.outside} OC con camión fuera de esta consulta</AlertTitle>
              <AlertDescription>
                Los kilos y montos solo incluyen las OC cargadas. Limpia la búsqueda, revisa los filtros o carga más órdenes para recuperar el resto.
              </AlertDescription>
            </Alert>
          ) : null}
          {reviewOrders ? (
            <PreDespachoReview
              orders={reviewOrders}
              outside={board.outside}
              visibleIds={new Set(sortedPlanningRows.map((o) => o.document_id))}
              trucks={trucks}
              onCancel={() => setReviewOrders(null)}
              onContinue={(dispatchByTruck) => {
                writePlanificacionPayload({
                  submittedAt: new Date().toISOString(),
                  planSessionId: createPlanSessionId(),
                  orders: reviewOrders,
                  dispatchByTruck,
                })
                router.push("/distribuidora/planificacion")
              }}
            />
          ) : null}
          {planificacionFeedback ? (
            <Alert>
              <AlertTitle>No se puede continuar</AlertTitle>
              <AlertDescription>{planificacionFeedback}</AlertDescription>
            </Alert>
          ) : null}
          {trucksError ? (
            <Alert variant="destructive">
              <AlertTitle>Camiones</AlertTitle>
              <AlertDescription>{trucksError}</AlertDescription>
            </Alert>
          ) : trucks.length === 0 ? (
            <Alert>
              <AlertTitle>Camiones</AlertTitle>
              <AlertDescription>
                ⚠️ No hay camiones disponibles
              </AlertDescription>
            </Alert>
          ) : null}
          {hasSearched ? (
            <PreDespachoLoadBoard board={board} filter={loadFilter} onFilter={changeLoadFilter} />
          ) : null}
          {hasSearched ? (
          <div className="flex flex-wrap items-end gap-3 border-t border-lq-line pt-3">
            <label className="grid min-w-[7.75rem] flex-1 gap-2 text-[13px] font-medium">
              Comuna
              <select className="h-10 min-w-0 rounded-lg border bg-background px-2 text-sm sm:h-9"
                value={city} onChange={e => { setCity(e.target.value); setSelection(new Set()) }}>
                <option value="">Todas</option>
                {cityOptions.map(option => <option key={option}>{option}</option>)}
              </select>
            </label>
            <label className="grid min-w-[7.75rem] flex-1 gap-2 text-[13px] font-medium">
              Día de entrega
              <select className="h-10 min-w-0 rounded-lg border bg-background px-2 text-sm sm:h-9"
                value={deliveryDay} onChange={e => { setDeliveryDay(e.target.value); setSelection(new Set()) }}>
                <option value="">Todos</option>
                {dayOptions.map(option => <option key={option}>{option}</option>)}
              </select>
            </label>
            <div className="space-y-2">
              <Label className="text-[13px]">Ordenar por</Label>
              <Select
                value={planningSortBy}
                onValueChange={(v) => setPlanningSortBy(v as PlanningSortKey)}
                disabled={loading}
              >
                <SelectTrigger className="h-11 w-full text-sm sm:h-9 sm:w-[207px]">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="oc">OC de mayor a menor</SelectItem>
                  <SelectItem value="municipality">Comuna (A–Z)</SelectItem>
                  <SelectItem value="weight">Mayor peso</SelectItem>
                  <SelectItem value="amount">Mayor monto</SelectItem>
                </SelectContent>
              </Select>
            </div>
            <div className="flex min-h-11 items-center gap-3 sm:min-h-9">
              <Switch
                id="prep-group-muni"
                checked={groupByMunicipality}
                onCheckedChange={(v) => setGroupByMunicipality(v === true)}
                disabled={loading}
              />
              <Label htmlFor="prep-group-muni" className="text-sm font-medium">
                Agrupar por comuna
              </Label>
            </div>
          </div>
          ) : null}
          {hasSearched ? (
            <div className="flex flex-wrap items-center justify-between gap-1 text-xs text-lq-muted">
              <span>{sortedPlanningRows.length} de {safePlanningRows.length} OC visibles · Los filtros de la tabla conservan la carga.</span>
              {filterActive ? <button type="button" className="font-medium text-foreground underline underline-offset-4"
                onClick={() => changeLoadFilter("all")}>Ver todas las cargadas</button> : null}
            </div>
          ) : null}
          {selectedIds.size > 0 && !dataStale ? (
            <SelectedOrdersBar selection={selectedIds} rows={safePlanningRows} assignments={truckIdByDoc} trucks={trucks}
              onAssign={(truck) => assignOrders(selectedIds, truck)} onClear={() => setSelection(new Set())} />
          ) : null}
          {hasSearched ? (
          <fieldset className="min-w-0" disabled={dataStale || loading || loadingMore}>
          <PreDespachoPlanningTable
            selectedIds={selectedIds}
            onSelectionChange={setSelection}
            blocks={groupedBlocks}
            groupByMunicipality={groupByMunicipality}
            trucks={trucks}
            trucksOrderedForGroupMenu={trucksOrderedForGroupMenu}
            lastSuggestedGroupTruckId={lastSuggestedGroupTruckId}
            truckIdByDoc={truckIdByDoc}
            clusterByDoc={clusterByDoc}
            allRowsForThresholds={safePlanningRows}
            loading={loading}
            statusFilterActive={Boolean(filterActive)}
            onGroupTruckPick={assignTruckToGroupWithChoice}
            onTruckChange={onPlanningTruckChange}
            onOpenWeight={handleOpenWeightSheet}
          />
          </fieldset>
          ) : (
            <p className="rounded-xl border border-dashed bg-muted/30 px-4 py-10 text-center text-sm text-lq-muted">
              Pulsa Buscar para ver las órdenes del período.
            </p>
          )}
          {planningHasMore ? (
            <div className="flex flex-col items-center gap-2 border-t border-border/60 pt-4">
              <p className="text-center text-[13px] text-muted-foreground">
                Hay más órdenes en este rango ({safePlanningRows.length} cargadas, máx.{" "}
                {PRE_DESPACHO_PAGE_LIMIT} por página).
              </p>
              <Button
                type="button"
                variant="outline"
                className="h-11 sm:h-9"
                disabled={loading || loadingMore}
                onClick={() => loadMorePlanning()}
              >
                {loadingMore ? (
                  <Loader2 className="mr-2 size-4 animate-spin" aria-hidden />
                ) : null}
                Cargar más órdenes
              </Button>
            </div>
          ) : null}
        </section>
      </TooltipProvider>

      <PreDespachoWeightSheet
        open={weightSheetOpen}
        onOpenChange={setWeightSheetOpen}
        row={weightSheetRow}
        mode={weightSheetMode}
        onRowUpdated={handleWeightRowUpdated}
        onSaved={() =>
          toast({
            title: "Peso actualizado y orden recalculada.",
          })
        }
      />

      <AlertDialog open={wideRangeConfirmOpen} onOpenChange={setWideRangeConfirmOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>¿Cargar rango amplio?</AlertDialogTitle>
            <AlertDialogDescription>
              {PRE_DESPACHO_WIDE_RANGE_HINT} Al confirmar se ejecutará Buscar (hasta{" "}
              {PRE_DESPACHO_PAGE_LIMIT} órdenes por página; puede usar Cargar más después).
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancelar</AlertDialogCancel>
            <AlertDialogAction
              onClick={() => {
                setWideRangeConfirmOpen(false)
                void executeSearch()
              }}
            >
              Sí, buscar
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <AlertDialog
        open={bulkTruckSuggest != null}
        onOpenChange={(o) => {
          if (!o) setBulkTruckSuggest(null)
        }}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Asignar el mismo camión</AlertDialogTitle>
            <AlertDialogDescription>
              {bulkTruckSuggest
                ? `Hay ${bulkTruckSuggest.ids.length} pedido(s) visibles en ${bulkTruckSuggest.municipality} sin camión → ¿asignar este camión?`
                : null}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel onClick={() => setBulkTruckSuggest(null)}>
              No
            </AlertDialogCancel>
            <AlertDialogAction onClick={() => confirmBulkTruckSuggest()}>
              Sí
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <Dialog open={detailOpen} onOpenChange={setDetailOpen}>
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>{detailRow?.municipality ?? "Comuna"}</DialogTitle>
            <DialogDescription>
              Resumen agregado en el rango de fechas y filtros actuales.
            </DialogDescription>
          </DialogHeader>
          {detailRow ? (
            <dl className="grid gap-2 text-sm">
              <div className="flex justify-between gap-4">
                <dt className="text-muted-foreground">Clientes únicos</dt>
                <dd className="font-medium tabular-nums">
                  {Number(detailRow.clientes_unicos).toLocaleString("es-CL")}
                </dd>
              </div>
              <div className="flex justify-between gap-4">
                <dt className="text-muted-foreground">Pedidos</dt>
                <dd className="font-medium tabular-nums">
                  {Number(detailRow.pedidos).toLocaleString("es-CL")}
                </dd>
              </div>
              <div className="flex justify-between gap-4">
                <dt className="text-muted-foreground">Venta total</dt>
                <dd className="font-medium tabular-nums">
                  {formatClp(Number(detailRow.total_ventas))}
                </dd>
              </div>
            </dl>
          ) : null}
        </DialogContent>
      </Dialog>
    </div>
  )
}
