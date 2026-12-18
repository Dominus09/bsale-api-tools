"use client"

import {Rules} from "../gestion-vendedores/rules"
import {useAuthMe} from "@/lib/use-auth-me"
import { useCallback, useEffect, useMemo, useRef, useState } from "react"
import { Check, ImagePlus, Loader2, Search } from "lucide-react"
import { ProductPhotoDialog } from "@/components/distribuidora/product-photo-dialog"
import { getPalletData, getPalletStats, patchPalletBoxes, type ProductPalletData } from "@/lib/product-pallets"

import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card"
import { Checkbox } from "@/components/ui/checkbox"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import {
  getStoredCompanyId, getStoredCompanyName,
  getProductsMaster,
  getProductMasterTypes,
  type ProductPhotoFilter,
  type ProductPhotoInventoryStatus,
  type ProductStockFilter,
  type ProductStockInventoryStatus,
  getProductsMasterLogisticsStats,
  getSuppliers,
  patchProductMasterById,
  getAuthMe,
  type GetProductsMasterParams,
  type ProductMasterLogisticsPatch,
  type ProductMasterRow,
  type ProductsMasterLogisticsStats,
  type Supplier,
} from "@/lib/api"
import { cn } from "@/lib/utils"

const NONE_SELECT = "__none__"
const FILTER_ALL_SUPPLIERS = "__all__"
const FILTER_ALL_TYPES = "__all_types__"

type LogisticsField =
  | "units_per_box"
  | "weight_box_kg"
  | "height_cm"
  | "width_cm"
  | "length_cm"

function formatCount(n: number): string {
  return n.toLocaleString("es-CL")
}

function productLabel(row: ProductMasterRow): string {
  const pn = (row.product_name || "").trim()
  const vn = (row.variant_name || "").trim()
  if (pn && vn && pn !== vn) return `${pn} — ${vn}`
  return pn || vn || "—"
}

function formatSyncAt(iso: string | null | undefined): string {
  if (!iso) return "—"
  try {
    return new Date(iso).toLocaleString("es-CL", {
      dateStyle: "short",
      timeStyle: "short",
    })
  } catch {
    return iso
  }
}

function parseOptionalNumber(raw: string): number | null | undefined {
  const t = raw.trim()
  if (t === "") return undefined
  const n = Number.parseFloat(t.replace(",", "."))
  if (!Number.isFinite(n) || n < 0) return null
  return n
}

function logisticsPayloadFromRow(row: ProductMasterRow): ProductMasterLogisticsPatch {
  const hasCxC = row.units_per_box != null && row.units_per_box > 0
  const hasPeso = row.weight_box_kg != null && row.weight_box_kg > 0
  const hasAlto = row.height_cm != null && row.height_cm > 0
  const hasAncho = row.width_cm != null && row.width_cm > 0
  const hasLargo = row.length_cm != null && row.length_cm > 0
  return {
    logistics_completed: hasCxC && hasPeso && hasAlto && hasAncho && hasLargo,
  }
}

function InlineNumberInput({
  value,
  disabled,
  className,
  placeholder,
  onCommit,
}: {
  value: number | null | undefined
  disabled?: boolean
  className?: string
  placeholder?: string
  onCommit: (parsed: number | null | undefined) => void
}) {
  const [local, setLocal] = useState(
    value != null && Number.isFinite(value) ? String(value) : "",
  )

  useEffect(() => {
    setLocal(value != null && Number.isFinite(value) ? String(value) : "")
  }, [value])

  return (
    <Input
      type="text"
      inputMode="decimal"
      className={cn("h-8 w-[5.5rem] tabular-nums", className)}
      placeholder={placeholder}
      disabled={disabled}
      value={local}
      onChange={(e) => setLocal(e.target.value)}
      onBlur={() => {
        const parsed = parseOptionalNumber(local)
        const prev =
          value != null && Number.isFinite(value) ? value : undefined
        if (parsed === undefined && prev === undefined) return
        if (parsed != null && prev != null && parsed === prev) return
        onCommit(parsed)
      }}
      onKeyDown={(e) => {
        if (e.key === "Enter") (e.target as HTMLInputElement).blur()
      }}
    />
  )
}

export default function MaestroLogisticoPage() {
  const [company, setCompany] = useState<{id: number; name: string} | null>(null)
  useEffect(() => {
    function readSelection() {
      const id = getStoredCompanyId()
      if (!id) {
        setCompany(null)
        window.location.replace("/company-selector?from=maestro")
        return
      }
      setCompany({id, name: getStoredCompanyName() || "Empresa " + id})
    }
    readSelection()
    window.addEventListener("storage", readSelection)
    return () => window.removeEventListener("storage", readSelection)
  }, [])
  if (!company) return <p>Verificando empresa…</p>
  return <CompanyMaster key={company.id} companyId={company.id} companyName={company.name} />
}

function CompanyMaster({companyId, companyName}: {companyId: number; companyName: string}) {
  const [commercial,switchTab]=useState(false)
  const {staff,meState,reload}=useAuthMe()
  useEffect(()=>{switchTab(new URLSearchParams(window.location.search).get("tab")==="comercial")},[])
  function selectTab(value:boolean){
    const url=new URL(window.location.href)
    if(value)url.searchParams.set("tab","comercial")
    else url.searchParams.delete("tab")
    window.history.replaceState(window.history.state,"",url)
    switchTab(value)
    if(!value)setListRevision(n=>n+1)
  }
  const [rows, setRows] = useState<ProductMasterRow[]>([])
  const [suppliers, setSuppliers] = useState<Supplier[]>([])
  const [loading, setLoading] = useState(true)
  const [suppliersLoading, setSuppliersLoading] = useState(true)
  const [error, setError] = useState("")
  const [suppliersError, setSuppliersError] = useState("")
  const [pendingBarcodes, setPendingBarcodes] = useState<Set<string>>(() => new Set())
  const [rowErrors, setRowErrors] = useState<Record<string, string>>({})
  const [saveSuccessBarcodes, setSaveSuccessBarcodes] = useState<Set<string>>(() => new Set())
  const saveFlashTimeoutsRef = useRef<Map<string, ReturnType<typeof setTimeout>>>(new Map())

  const [filterLogisticsIncomplete, setFilterLogisticsIncomplete] = useState(false)
  const [filterSupplierId, setFilterSupplierId] = useState<string>(FILTER_ALL_SUPPLIERS)
  const [filterType, setFilterType] = useState(FILTER_ALL_TYPES)
  const [filterPhoto, setFilterPhoto] = useState<ProductPhotoFilter>("all")
  const [filterStock, setFilterStock] = useState<ProductStockFilter>("all")
  const [stockInventory, setStockInventory] = useState<(ProductStockInventoryStatus & { company_ids_with_data?: number[] }) | null>(null)
  const [productTypes, setProductTypes] = useState<string[]>([])
  const [typesLoading, setTypesLoading] = useState(true)
  const [typesError, setTypesError] = useState("")
  const [inventory, setInventory] = useState<(ProductPhotoInventoryStatus & { stale?: boolean }) | null>(null)
  const [listRevision, setListRevision] = useState(0)
  const [searchInput, setSearchInput] = useState("")
  const [debouncedSearch, setDebouncedSearch] = useState("")
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(50)
  const [photoProduct, setPhotoProduct] = useState<ProductMasterRow | null>(null)
  const [photoAccess, setPhotoAccess] = useState<boolean | null>(null)
  const [palletRows, setPalletRows] = useState<Record<number, ProductPalletData>>({})
  const [palletReady, setPalletReady] = useState(false)
  const [palletWrites, setPalletWrites] = useState(false)
  const [palletCoverage, setPalletCoverage] = useState<{ total: number | null; with_boxes_per_pallet: number | null } | null>(null)
  const [palletError, setPalletError] = useState("")
  const [palletRevision, setPalletRevision] = useState(0)
  const [palletSaving, setPalletSaving] = useState<number | null>(null)
  useEffect(() => {
    let active = true
    void getAuthMe().then(me => { if (active) setPhotoAccess(me.management_access === true && (!me.apps || me.apps.includes("erp"))) }).catch(() => { if (active) setPhotoAccess(false) })
    return () => { active = false }
  }, [])
  const [total, setTotal] = useState(0)
  // One request per page; no per-row fetches. Keep legacy API unchanged.
  const rowIds = useMemo(() => rows.map(row => row.id).join(","), [rows])
  useEffect(() => {
    if (!photoAccess || !rowIds) { setPalletRows({}); return }
    const controller = new AbortController()
    setPalletRows({}); setPalletReady(false); setPalletWrites(false); setPalletError("")
    void getPalletData(rowIds, controller.signal).then(data => {
      if (controller.signal.aborted) return
      setPalletReady(data.schema_ready); setPalletWrites(data.writes_enabled)
      setPalletRows(Object.fromEntries(data.items.map(item => [item.id, item])))
    }).catch(e => { if (!controller.signal.aborted) setPalletError(e instanceof Error ? e.message : "No se pudieron cargar cajas por pallet.") })
    return () => controller.abort()
  }, [photoAccess, rowIds])
  useEffect(() => {
    if (!photoAccess) return
    const controller = new AbortController()
    void getPalletStats(controller.signal, companyId).then(data => { if (!controller.signal.aborted) setPalletCoverage(data) }).catch(() => undefined)
    return () => controller.abort()
  }, [photoAccess, palletRevision])
  async function savePallet(row: ProductMasterRow, raw: string) {
    const clean = raw.trim()
    const value = clean === "" ? null : Number(clean)
    if (value !== null && (!/^\d+$/.test(clean) || !Number.isSafeInteger(value) || value < 1 || value > 2147483647)) {
      setPalletError("Cajas por pallet debe ser un número entero positivo."); setPalletRevision(v => v + 1); return
    }
    if (!palletWrites || palletSaving !== null || palletRows[row.id]?.boxes_per_pallet === value) return
    setPalletSaving(row.id); setPalletError("")
    try {
      const result = await patchPalletBoxes(row.id, value)
      setPalletRows(prev => ({ ...prev, [row.id]: result })); setPalletRevision(v => v + 1)
    } catch (e) { setPalletError(e instanceof Error ? e.message : "No se pudo guardar el pallet."); setPalletRevision(v => v + 1) }
    finally { setPalletSaving(null) }
  }

  const [stats, setStats] = useState<ProductsMasterLogisticsStats | null>(null)
  const [statsLoading, setStatsLoading] = useState(true)
  const [statsError, setStatsError] = useState("")

  const clearSaveSuccessFlash = useCallback((barcode: string) => {
    const id = saveFlashTimeoutsRef.current.get(barcode)
    if (id !== undefined) {
      window.clearTimeout(id)
      saveFlashTimeoutsRef.current.delete(barcode)
    }
    setSaveSuccessBarcodes((prev) => {
      if (!prev.has(barcode)) return prev
      const next = new Set(prev)
      next.delete(barcode)
      return next
    })
  }, [])

  const flashSaveSuccess = useCallback(
    (barcode: string) => {
      const m = saveFlashTimeoutsRef.current
      const prevId = m.get(barcode)
      if (prevId !== undefined) window.clearTimeout(prevId)
      setSaveSuccessBarcodes((prev) => {
        const next = new Set(prev)
        next.add(barcode)
        return next
      })
      const tid = window.setTimeout(() => {
        setSaveSuccessBarcodes((prev) => {
          const next = new Set(prev)
          next.delete(barcode)
          return next
        })
        m.delete(barcode)
      }, 2000)
      m.set(barcode, tid)
    },
    [],
  )

  useEffect(() => {
    return () => {
      saveFlashTimeoutsRef.current.forEach((id) => window.clearTimeout(id))
      saveFlashTimeoutsRef.current.clear()
    }
  }, [])

  useEffect(() => {
    const t = window.setTimeout(() => setDebouncedSearch(searchInput.trim()), 400)
    return () => window.clearTimeout(t)
  }, [searchInput])

  useEffect(() => {
    const controller = new AbortController()
    void getProductMasterTypes(controller.signal, companyId).then(types => {
      if (!controller.signal.aborted) setProductTypes(types)
    }).catch(e => { if (!controller.signal.aborted) setTypesError(e instanceof Error ? e.message : "Tipos no disponibles") })
      .finally(() => { if (!controller.signal.aborted) setTypesLoading(false) })
    return () => controller.abort()
  }, [])

  const filterQueryParams = useMemo((): GetProductsMasterParams => {
    const p: GetProductsMasterParams = {company_id: companyId}
    if (debouncedSearch) p.search = debouncedSearch
    if (filterType !== FILTER_ALL_TYPES) p.product_type = filterType.slice(5)
    if (photoAccess) { p.management_page = true; p.photo_status = filterPhoto; p.include_stock = true; p.stock_status = filterStock }
    if (filterLogisticsIncomplete) p.logistics_incomplete = true
    if (filterSupplierId !== FILTER_ALL_SUPPLIERS) {
      const id = Number.parseInt(filterSupplierId, 10)
      if (Number.isFinite(id)) p.supplier_id = id
    }
    return p
  }, [debouncedSearch, filterLogisticsIncomplete, filterSupplierId, filterType, filterPhoto, filterStock, photoAccess])

  useEffect(() => {
    setPage(0)
  }, [debouncedSearch, filterLogisticsIncomplete, filterSupplierId, filterType, filterPhoto, filterStock, pageSize, photoAccess])

  useEffect(() => {
    if (photoAccess === null) return
    let cancelled = false
    const controller = new AbortController()
    async function load() {
      setLoading(true)
      setError("")
      try {
        const data = await getProductsMaster({
          ...filterQueryParams,
          limit: pageSize,
          offset: page * pageSize,
        }, controller.signal)
        if (!cancelled) {
          setRows(data.items)
          setTotal(data.total)
          setInventory(data.photo_inventory ?? null)
          setStockInventory(data.stock_inventory ?? null)
          if (page > 0 && page * pageSize >= data.total) setPage(Math.max(0, Math.ceil(data.total / pageSize) - 1))
        }
      } catch (e) {
        if (!cancelled) {
          setError(e instanceof Error ? e.message : "No se pudieron cargar los productos")
          // Preserve the last successful page read-only until a retry succeeds.
        }
      } finally {
        if (!cancelled) setLoading(false)
      }
    }
    load()
    return () => {
      cancelled = true
      controller.abort()
    }
  }, [filterQueryParams, page, pageSize, listRevision, photoAccess])

  useEffect(() => {
    let cancelled = false
    async function loadStats() {
      setStatsLoading(true)
      setStatsError("")
      try {
        const s = await getProductsMasterLogisticsStats(companyId)
        if (!cancelled) setStats(s)
      } catch {
        if (!cancelled) {
          setStats(null)
          setStatsError("No se pudieron cargar los KPIs")
        }
      } finally {
        if (!cancelled) setStatsLoading(false)
      }
    }
    loadStats()
    return () => {
      cancelled = true
    }
  }, [])

  useEffect(() => {
    let cancelled = false
    async function loadSuppliers() {
      setSuppliersLoading(true)
      setSuppliersError("")
      try {
        const list = await getSuppliers()
        if (!cancelled) {
          setSuppliers(
            [...list].sort((a, b) =>
              a.name.localeCompare(b.name, "es", { sensitivity: "base" }),
            ),
          )
        }
      } catch {
        if (!cancelled) {
          setSuppliers([])
          setSuppliersError("No se pudieron cargar los proveedores")
        }
      } finally {
        if (!cancelled) setSuppliersLoading(false)
      }
    }
    loadSuppliers()
    return () => {
      cancelled = true
    }
  }, [])

  const setPending = useCallback((barcode: string, on: boolean) => {
    setPendingBarcodes((prev) => {
      const next = new Set(prev)
      if (on) next.add(barcode)
      else next.delete(barcode)
      return next
    })
  }, [])

  const patchRow = useCallback(
    async (
      row: ProductMasterRow,
      patch: ProductMasterLogisticsPatch,
      optimistic: Partial<ProductMasterRow>,
    ) => {
      setRowErrors((e) => {
        const copy = { ...e }
        delete copy[String(row.id)]
        return copy
      })
      clearSaveSuccessFlash(String(row.id))
      setPending(String(row.id), true)
      const prev = row
      setRows((rs) =>
        rs.map((r) => (r.id === row.id ? { ...r, ...optimistic } : r)),
      )
      try {
        const updated = await patchProductMasterById(row.id, patch)
        setRows((rs) =>
          rs.map((r) =>
            r.id === row.id
              ? {
                  ...r,
                  supplier_id: updated.supplier_id,
                  units_per_box: updated.units_per_box ?? r.units_per_box,
                  weight_box_kg: updated.weight_box_kg ?? r.weight_box_kg,
                  height_cm: updated.height_cm ?? r.height_cm,
                  width_cm: updated.width_cm ?? r.width_cm,
                  length_cm: updated.length_cm ?? r.length_cm,
                  weight_unit_kg: updated.weight_unit_kg ?? r.weight_unit_kg,
                  volume_m3: updated.volume_m3 ?? r.volume_m3,
                  logistics_completed:
                    updated.logistics_completed ?? r.logistics_completed,
                  updated_at: updated.updated_at ?? r.updated_at,
                }
              : r,
          ),
        )
        flashSaveSuccess(String(row.id))
      } catch {
        setRows((rs) =>
          rs.map((r) => (r.id === row.id ? prev : r)),
        )
        setRowErrors((e) => ({
          ...e,
          [String(row.id)]: "No se pudo guardar",
        }))
      } finally {
        setPending(String(row.id), false)
      }
    },
    [clearSaveSuccessFlash, flashSaveSuccess, setPending],
  )

  const handleLogisticsField = useCallback(
    async (row: ProductMasterRow, field: LogisticsField, parsed: number | null | undefined) => {
      if (parsed === undefined) return
      if (parsed === null) return
      const patch: ProductMasterLogisticsPatch = { [field]: parsed }
      const optimistic: Partial<ProductMasterRow> = { [field]: parsed }
      const nextRow = { ...row, ...optimistic }
      Object.assign(patch, logisticsPayloadFromRow(nextRow))
      if (patch.logistics_completed != null) {
        optimistic.logistics_completed = patch.logistics_completed
      }
      await patchRow(row, patch, optimistic)
    },
    [patchRow],
  )

  const handleSupplierChange = useCallback(
    async (row: ProductMasterRow, value: string) => {
      const nextId: number | null =
        value === NONE_SELECT ? null : Number.parseInt(value, 10)
      if (value !== NONE_SELECT && !Number.isFinite(nextId)) return
      if (row.supplier_id === nextId) return
      await patchRow(row, { supplier_id: nextId }, { supplier_id: nextId })
    },
    [patchRow],
  )

  const pageFrom = total === 0 ? 0 : page * pageSize + 1
  const pageTo = Math.min((page + 1) * pageSize, total)
  const tabs=<div className="flex flex-wrap gap-2">
    <Button variant={commercial?"outline":"default"} onClick={()=>selectTab(false)}>Logística</Button>
    <Button variant={commercial?"default":"outline"} onClick={()=>selectTab(true)}>Clasificación comercial</Button>
  </div>
  if(commercial)return <div className="space-y-4">
    <div className="flex flex-wrap items-center gap-3">
      <Badge variant="secondary">Empresa {companyId} · {companyName}</Badge>
      <Button variant="outline" size="sm" onClick={()=>window.location.assign("/company-selector?from=maestro")}>Cambiar empresa</Button>
    </div>
    {tabs}
    {companyId!==3?<p>Selecciona la empresa 3 para clasificar los productos de ruta de Bodega Central.</p>:
      meState==="loading"?<p>Verificando acceso…</p>:
      meState!=="ok"?<Button onClick={()=>void reload()}>No se pudo verificar tu cuenta. Reintentar</Button>:
      !staff?.is_owner?<p>La clasificación de ruta requiere una cuenta de gerencia con permiso OWNER.</p>:<Rules master/>}
  </div>
  const canPrev = !error && page > 0 && !loading
  const canNext = !error && !loading && (page + 1) * pageSize < total
  const selectDisabled = suppliersLoading || !!suppliersError || suppliers.length === 0

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-3">
          <Badge variant="secondary">Empresa {companyId} · {companyName}</Badge>
          <Button type="button" variant="outline" size="sm" onClick={() => window.location.assign("/company-selector?from=maestro")}>Cambiar empresa</Button>
        </div>
        {tabs}
      </div>
      <div>
        <h1 className="text-[28px] font-semibold leading-8 tracking-[-0.02em] text-lq-ink sm:text-[32px] sm:leading-9 font-semibold">Maestro logístico productos</h1>
        <p className="text-sm text-muted-foreground">
          Los productos y el stock corresponden a la empresa seleccionada. Las fichas logísticas se comparten por código de barras.
        </p>
      </div>

      {error ? (
        <div className="rounded-md border border-destructive/30 bg-destructive/10 px-3 py-2 text-sm text-destructive">
          {error}
          {rows.length > 0 && <p>Resultados anteriores en modo de lectura. Los filtros actuales no se pudieron aplicar.</p>}
          <Button type="button" variant="outline" size="sm" onClick={() => setListRevision(v => v + 1)}>Reintentar</Button>
        </div>
      ) : null}

      {suppliersError ? (
        <div className="rounded-md border border-destructive/30 bg-destructive/10 px-3 py-2 text-sm text-destructive">
          {suppliersError}
        </div>
      ) : null}

      {statsError ? (
        <div className="rounded-md border border-destructive/30 bg-destructive/10 px-3 py-2 text-sm text-destructive">
          {statsError}
        </div>
      ) : null}

      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-6">
        {(
          [
            ["Productos", stats?.total],
            ["Con proveedor", stats?.with_supplier],
            ["Con CxC", stats?.with_units_per_box],
            ["Con peso", stats?.with_weight],
            ["Con dimensiones", stats?.with_dimensions],
            ["Completitud", stats?.completeness_pct, true],
          ] as const
        ).map(([label, value, isPct]) => (
          <Card key={label} className="shadow-none">
            <CardContent className="py-4">
              <p className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
                {label}
              </p>
              <p className="mt-1 text-2xl font-semibold tabular-nums text-foreground">
                {statsLoading ? (
                  <Loader2 className="size-5 animate-spin text-muted-foreground" />
                ) : isPct ? (
                  `${value ?? 0}%`
                ) : (
                  formatCount(Number(value ?? 0))
                )}
              </p>
            </CardContent>
          </Card>
        ))}
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Catálogo maestro</CardTitle>
        </CardHeader>
        <CardContent className="space-y-4">
          <div className="flex flex-col gap-4 border-b border-border pb-4 sm:flex-row sm:flex-wrap sm:items-end">
            <div className="flex items-center gap-2">
              <Checkbox
                id="filter-logistics-incomplete"
                checked={filterLogisticsIncomplete}
                onCheckedChange={(v) => setFilterLogisticsIncomplete(v === true)}
              />
              <Label
                htmlFor="filter-logistics-incomplete"
                className="cursor-pointer text-sm font-medium"
              >
                Solo datos logísticos incompletos
              </Label>
            </div>

            <div className="flex min-w-[200px] flex-1 flex-col gap-1.5 sm:max-w-xs">
              <Label className="text-xs text-muted-foreground">Proveedor</Label>
              <Select
                value={filterSupplierId}
                disabled={suppliersLoading || !!suppliersError}
                onValueChange={setFilterSupplierId}
              >
                <SelectTrigger className="h-9 w-full">
                  <SelectValue placeholder="Todos" />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={FILTER_ALL_SUPPLIERS}>Todos</SelectItem>
                  {suppliers.map((s) => (
                    <SelectItem key={s.id} value={String(s.id)}>
                      {s.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <div className="flex min-w-[190px] flex-1 flex-col gap-1.5 sm:max-w-xs">
              <Label className="text-xs text-muted-foreground">Tipo de producto</Label>
              <Select value={filterType} onValueChange={setFilterType} disabled={typesLoading || !!typesError}>
                <SelectTrigger aria-label="Tipo de producto" className="h-9 w-full"><SelectValue placeholder="Todos los tipos" /></SelectTrigger>
                <SelectContent>
                  <SelectItem value={FILTER_ALL_TYPES}>Todos los tipos</SelectItem>
                  {productTypes.map(type => <SelectItem key={type} value={"type:" + type}>{type}</SelectItem>)}
                </SelectContent>
              </Select>
              {typesError ? <p className="text-xs text-destructive">{typesError}</p> : null}
            </div>
            {photoAccess ? <div className="flex min-w-[180px] flex-1 flex-col gap-1.5 sm:max-w-[220px]">
              <Label className="text-xs text-muted-foreground">Fotografía WebP</Label>
              <Select value={filterPhoto} onValueChange={v => setFilterPhoto(v as ProductPhotoFilter)}>
                <SelectTrigger aria-label="Filtrar fotografías" className="h-9 w-full"><SelectValue /></SelectTrigger>
                <SelectContent><SelectItem value="all">Todas</SelectItem><SelectItem value="with">Con foto</SelectItem><SelectItem value="without">Sin foto</SelectItem></SelectContent>
              </Select>
            </div> : null}
            {photoAccess ? <div className="flex min-w-[180px] flex-1 flex-col gap-1.5 sm:max-w-[220px]">
              <Label className="text-xs text-muted-foreground">Stock de la empresa</Label>
              <Select value={filterStock} onValueChange={v => { setPage(0); setFilterStock(v as ProductStockFilter) }}>
                <SelectTrigger aria-label="Filtrar stock de la empresa" className="h-9 w-full"><SelectValue /></SelectTrigger>
                <SelectContent><SelectItem value="all">Todos</SelectItem><SelectItem value="with">Con stock</SelectItem><SelectItem value="without">Saldo cero o negativo</SelectItem><SelectItem value="unknown">Sin datos de stock</SelectItem></SelectContent>
              </Select>
            </div> : null}
            <div className="flex min-w-[220px] flex-1 flex-col gap-1.5 sm:max-w-md">
              <Label htmlFor="logistics-search" className="text-xs text-muted-foreground">
                Buscar producto, SKU, variante o código de barras
              </Label>
              <div className="relative">
                <Search className="absolute left-2.5 top-1/2 size-4 -translate-y-1/2 text-muted-foreground" />
                <Input
                  id="logistics-search"
                  className="h-9 pl-9"
                  placeholder="Nombre, SKU, ID o barcode…"
                  value={searchInput}
                  onChange={(e) => setSearchInput(e.target.value)}
                  autoComplete="off"
                />
              </div>
            </div>
          </div>

          {photoAccess ? <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border bg-muted/20 px-3 py-2 text-xs">
            <div><span className="font-medium">Fotos del catálogo · GitHub</span><p className="mt-0.5 text-muted-foreground">{loading ? "Consultando inventario…" : inventory?.available ? `${formatCount(inventory.file_count ?? 0)} archivos WebP · ${inventory.stale ? "Inventario anterior, puede haber cambios desde" : "Verificado"} ${formatSyncAt(inventory.checked_at)}` : "Inventario no verificado. No se puede confirmar qué productos tienen foto."}</p><p className="text-muted-foreground">Coincidencia por código de barras. No confirma que la imagen esté visible en el sitio publicado.</p></div>
            <Button type="button" variant="outline" size="sm" disabled={loading} onClick={() => setListRevision(v => v + 1)}>Volver a consultar</Button>
          </div> : null}
          {photoAccess ? <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border bg-muted/20 px-3 py-2 text-xs">
            <div><span className="font-medium">Stock de {companyName} · Todas sus oficinas, incluidas las auxiliares</span>
              <p className="mt-0.5 text-muted-foreground">{loading ? "Consultando existencias…" : stockInventory?.available ? "Última actualización · " + formatSyncAt(stockInventory.latest_sync_at) : stockInventory?.reason || "Sin datos de stock para esta empresa."}</p>
            </div>
          </div> : null}
          <div className="flex flex-wrap items-center justify-between gap-3">
            <p className="text-xs text-muted-foreground">Filtros aplicados a todos los productos de la empresa</p>
            <div className="flex items-center gap-2"><Label className="text-xs">Filas por página</Label><Select value={String(pageSize)} onValueChange={v => { setPage(0); setPageSize(Number(v)) }}><SelectTrigger aria-label="Filas por página" className="h-9 w-24"><SelectValue /></SelectTrigger><SelectContent>{[25, 50, 100].map(n => <SelectItem key={n} value={String(n)}>{n}</SelectItem>)}</SelectContent></Select></div>
          </div>
          {photoAccess ? <div className="flex flex-wrap items-center gap-3 rounded-lg border bg-muted/20 p-3 text-sm"><strong>Cobertura de pallet</strong><span className="text-muted-foreground">{palletCoverage?.with_boxes_per_pallet != null ? `${palletCoverage.with_boxes_per_pallet.toLocaleString("es-CL")} de ${palletCoverage.total?.toLocaleString("es-CL")} productos activos` : "Sin datos verificados / migración pendiente"}</span>{palletReady && !palletWrites ? <span className="text-xs text-muted-foreground">Edición deshabilitada</span> : null}</div> : null}
          {palletError ? <p role="alert" className="text-sm text-destructive">{palletError}</p> : null}
          <div className="overflow-x-auto">
            <table inert={!!error} className="w-full min-w-[1100px]">
              <thead>
                <tr className="border-b border-border text-left text-sm font-medium text-muted-foreground">
                  <th className="pb-3 pr-3">Producto</th>
                  <th className="pb-3 pr-3">Código barra</th>
                  {photoAccess ? <th className="pb-3 pr-3">Stock (un.)</th> : null}
                  <th className="pb-3 pr-3">CxC</th>
                  {photoAccess ? <th className="pb-3 pr-3">Cajas / pallet</th> : null}
                  <th className="pb-3 pr-3">Peso caja (kg)</th>
                  <th className="pb-3 pr-3">Alto (cm)</th>
                  <th className="pb-3 pr-3">Ancho (cm)</th>
                  <th className="pb-3 pr-3">Largo (cm)</th>
                  <th className="pb-3 pr-3">Proveedor</th>
                  <th className="pb-3">Última sync Bsale</th>
                </tr>
              </thead>
              <tbody>
                {loading ? (
                  <tr>
                    <td colSpan={photoAccess ? 11 : 9} className="py-6 text-center text-sm text-muted-foreground">
                      Cargando…
                    </td>
                  </tr>
                ) : rows.length === 0 ? (
                  <tr>
                    <td colSpan={photoAccess ? 11 : 9} className="py-6 text-center text-sm text-muted-foreground">
                      {error ? "No se pudo cargar el listado" : "No hay productos para mostrar"}
                    </td>
                  </tr>
                ) : (
                  rows.map((row) => {
                    const pending = pendingBarcodes.has(String(row.id))
                    const showSaved = saveSuccessBarcodes.has(String(row.id))
                    const supplierValue =
                      row.supplier_id != null ? String(row.supplier_id) : NONE_SELECT
                    const orphanSupplier =
                      row.supplier_id != null &&
                      !suppliers.some((s) => s.id === row.supplier_id)

                    return (
                      <tr
                        key={`${row.id}-${row.barcode}`}
                        className={cn(
                          "group border-b border-border last:border-0",
                          pending && "bg-muted/40",
                        )}
                      >
                        <td className="py-2.5 pr-3 align-middle">
                          <div className="max-w-[220px]">
                            <p className="text-sm font-medium leading-snug">
                              {productLabel(row)}
                            </p>
                            {photoAccess ? <div className="mt-2 flex flex-wrap items-center gap-1.5"><Badge variant="outline" className={cn("text-[11px]", row.has_catalog_photo === true ? "border-emerald-500/30 text-emerald-700 dark:text-emerald-300" : row.has_catalog_photo === false ? "border-amber-500/30 text-amber-700 dark:text-amber-300" : "text-muted-foreground")}>{row.has_catalog_photo === true ? "Con foto" : row.has_catalog_photo === false ? "Sin foto" : "Sin verificar"}</Badge><Button type="button" variant="outline" size="sm" className="h-8 gap-1.5 text-xs" onClick={() => setPhotoProduct(row)}><ImagePlus className="size-3.5" /> Gestionar foto</Button></div> : null}
                            {row.product_type ? <p className="mt-1 text-xs font-medium text-muted-foreground">{row.product_type}</p> : null}
                            {row.sku ? <p className="mt-1 text-xs text-muted-foreground">SKU {row.sku}</p> : null}
                            {row.weight_unit_kg != null ? (
                              <p className="mt-0.5 text-xs text-muted-foreground tabular-nums">
                                Peso unit. ≈ {row.weight_unit_kg.toFixed(4)} kg
                              </p>
                            ) : null}
                            {row.logistics_completed ? (
                              <Badge variant="secondary" className="mt-1 text-[11px]">
                                Logística OK
                              </Badge>
                            ) : null}
                          </div>
                        </td>
                        <td className="py-2.5 pr-3 align-middle font-mono text-xs">
                          {row.barcode}
                        </td>
                        {photoAccess ? <td className="py-2.5 pr-3 align-middle tabular-nums">
                          {row.stock_consolidated == null ? <span className="text-xs text-muted-foreground">Sin dato</span> : <span className={cn("font-semibold whitespace-nowrap", row.stock_consolidated > 0 ? "text-emerald-700 dark:text-emerald-300" : row.stock_consolidated < 0 ? "text-destructive" : "text-muted-foreground")}>{row.stock_consolidated.toLocaleString("es-CL", { maximumFractionDigits: 4 })}</span>}
                          {row.stock_shared_barcode ? <p className="mt-1 text-[11px] text-amber-600 dark:text-amber-300">Barcode compartido</p> : null}
                          {row.stock_partial ? <p className="text-[11px] text-amber-600 dark:text-amber-300">Datos parciales</p> : null}
                        </td> : null}
                        <td className="py-2.5 pr-3 align-middle">
                          <InlineNumberInput
                            value={row.units_per_box}
                            disabled={pending}
                            placeholder="—"
                            onCommit={(parsed) => {
                              if (parsed === undefined || parsed === null) return
                              const n = Math.round(parsed)
                              if (n < 1) return
                              void handleLogisticsField(row, "units_per_box", n)
                            }}
                          />
                        </td>
                        {photoAccess ? <td className="py-2.5 pr-3 align-middle">
                          <Input key={`${row.id}-${palletRows[row.id]?.boxes_per_pallet ?? "empty"}-${palletRevision}`} type="text" inputMode="numeric" className="h-8 w-24 tabular-nums" aria-label={`Cajas por pallet de ${productLabel(row)}`} placeholder="Sin dato" defaultValue={palletRows[row.id]?.boxes_per_pallet ?? ""} disabled={!palletReady || !palletWrites || palletSaving !== null || pending} onBlur={e => void savePallet(row, e.currentTarget.value)} onKeyDown={e => { if (e.key === "Enter") e.currentTarget.blur() }} />
                          {palletRows[row.id]?.boxes_per_pallet && row.units_per_box && row.units_per_box > 0 ? <p className="mt-1 text-[11px] text-muted-foreground">{(palletRows[row.id].boxes_per_pallet! * row.units_per_box).toLocaleString("es-CL")} un.</p> : null}
                          {palletRows[row.id]?.boxes_per_pallet && row.weight_box_kg && row.weight_box_kg > 0 ? <p className="text-[11px] text-muted-foreground">{(palletRows[row.id].boxes_per_pallet! * row.weight_box_kg).toLocaleString("es-CL", { maximumFractionDigits: 2 })} kg carga</p> : null}
                        </td> : null}
                        <td className="py-2.5 pr-3 align-middle">
                          <InlineNumberInput
                            value={row.weight_box_kg}
                            disabled={pending}
                            onCommit={(parsed) => {
                              if (parsed === undefined || parsed === null) return
                              void handleLogisticsField(row, "weight_box_kg", parsed)
                            }}
                          />
                        </td>
                        <td className="py-2.5 pr-3 align-middle">
                          <InlineNumberInput
                            value={row.height_cm}
                            disabled={pending}
                            onCommit={(parsed) => {
                              if (parsed === undefined || parsed === null) return
                              void handleLogisticsField(row, "height_cm", parsed)
                            }}
                          />
                        </td>
                        <td className="py-2.5 pr-3 align-middle">
                          <InlineNumberInput
                            value={row.width_cm}
                            disabled={pending}
                            onCommit={(parsed) => {
                              if (parsed === undefined || parsed === null) return
                              void handleLogisticsField(row, "width_cm", parsed)
                            }}
                          />
                        </td>
                        <td className="py-2.5 pr-3 align-middle">
                          <InlineNumberInput
                            value={row.length_cm}
                            disabled={pending}
                            onCommit={(parsed) => {
                              if (parsed === undefined || parsed === null) return
                              void handleLogisticsField(row, "length_cm", parsed)
                            }}
                          />
                        </td>
                        <td className="py-2.5 pr-3 align-middle">
                          <div className="flex min-w-[180px] items-center gap-1.5">
                            <Select
                              value={supplierValue}
                              disabled={selectDisabled || pending}
                              onValueChange={(v) => void handleSupplierChange(row, v)}
                            >
                              <SelectTrigger className="h-8 w-full min-w-0">
                                <SelectValue placeholder="Proveedor…" />
                              </SelectTrigger>
                              <SelectContent>
                                <SelectItem value={NONE_SELECT}>Sin proveedor</SelectItem>
                                {orphanSupplier ? (
                                  <SelectItem value={String(row.supplier_id)}>
                                    Proveedor #{row.supplier_id}
                                  </SelectItem>
                                ) : null}
                                {suppliers.map((s) => (
                                  <SelectItem key={s.id} value={String(s.id)}>
                                    {s.name}
                                  </SelectItem>
                                ))}
                              </SelectContent>
                            </Select>
                            <span className="flex size-6 shrink-0 items-center justify-center">
                              {pending ? (
                                <Loader2 className="size-3.5 animate-spin text-muted-foreground" />
                              ) : showSaved ? (
                                <Check className="size-3.5 text-emerald-600 dark:text-emerald-300" strokeWidth={2.5} />
                              ) : null}
                            </span>
                          </div>
                          {rowErrors[String(row.id)] ? (
                            <p className="mt-0.5 text-xs text-destructive">
                              {rowErrors[String(row.id)]}
                            </p>
                          ) : null}
                        </td>
                        <td className="py-2.5 align-middle text-xs text-muted-foreground whitespace-nowrap">
                          {formatSyncAt(row.last_bsale_sync_at)}
                        </td>
                      </tr>
                    )
                  })
                )}
              </tbody>
            </table>
          </div>

          <div className="flex flex-col gap-3 border-t border-border pt-4 sm:flex-row sm:items-center sm:justify-between">
            <p className="text-sm text-muted-foreground">
              {error ? "Página sin actualizar" : <>Mostrando{" "}
              <span className="font-medium tabular-nums text-foreground">
                {pageFrom}–{pageTo}
              </span>{" "}
              de <span className="font-medium tabular-nums text-foreground">{total}</span></>}
            </p>
            <div className="flex gap-2">
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={!canPrev}
                onClick={() => setPage((p) => Math.max(0, p - 1))}
              >
                Anterior
              </Button>
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={!canNext}
                onClick={() => setPage((p) => p + 1)}
              >
                Siguiente
              </Button>
            </div>
          </div>
        </CardContent>
      </Card>
      {photoProduct ? <ProductPhotoDialog key={photoProduct.id} product={photoProduct} onPublished={() => setListRevision(v => v + 1)} onClose={() => setPhotoProduct(null)} /> : null}
    </div>
  )
}
