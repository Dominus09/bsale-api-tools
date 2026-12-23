"use client"

import { useCallback, useEffect, useMemo, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card"
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
  DialogDescription,
  DialogFooter,
} from "@/components/ui/dialog"
import { Label } from "@/components/ui/label"
import { Switch } from "@/components/ui/switch"
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import {
  ScanLine,
  Trash2,
  Printer,
  FileText,
  Upload,
  Search,
  Loader2,
  AlertCircle,
  Download,
  Users,
} from "lucide-react"
import {
  downloadEtiquetasExcelTemplate,
  mergeEtiquetasExcelRows,
  parseEtiquetasExcel,
} from "@/lib/etiquetas-excel"
import {
  getCompanies,
  getLabelPriceStatus,
  getPriceLists,
  getProductsMaster,
  getStoredCompanyId,
  getStoredCompanyName,
  type Company,
  type LabelPriceStatus,
  type PriceListRef,
} from "@/lib/api"
import { statusTimestamp } from "@/lib/etiquetas-revalidate"
import {
  resolveEtiquetas2PriceLists,
  type Etiquetas2ResolvedLists,
} from "@/lib/etiquetas2-price-lists"
import {
  hasDualPrices,
  lookupDualLabelProduct,
  resolveDualLabelProductsBatch,
  revalidateDualLabelRows,
  statusLabel,
  type Etiquetas2ProductRow,
  type SocioPriceStatus,
} from "@/lib/etiquetas2-dual-resolve"
import {
  estimateSocioLabelPages,
  generateSocioLabelsPdf,
  SOCIO_ESTANDAR_FORMAT,
  type SocioLabelPrintItem,
} from "@/lib/sucursales-labels-socios-pdf"
import { resolvePpumLabel } from "@/lib/etiquetas2-ppum"
import { QUILLOTANA_LOGO_GRUPO_URL } from "@/lib/quillotana-brand"

function formatCurrency(value: number | null) {
  if (value == null) return "—"
  return new Intl.NumberFormat("es-CL", {
    style: "currency",
    currency: "CLP",
    maximumFractionDigits: 0,
  }).format(value)
}

function statusBadgeClass(status: SocioPriceStatus): string {
  switch (status) {
    case "OK":
      return "bg-emerald-100 text-emerald-800"
    case "SIN_PRECIO_SOCIO":
      return "bg-amber-100 text-amber-900"
    case "REVISAR_PRECIO_SOCIO":
      return "bg-red-100 text-red-800"
  }
}

function PriceStatus({ status }: { status?: LabelPriceStatus }) {
  const timestamp = statusTimestamp(status ?? null)
  if (!status) return <p className="text-xs text-muted-foreground">Verificando precios…</p>
  return (
    <div className="text-xs text-muted-foreground">
      {timestamp && <p>Última actualización {timestamp}</p>}
      {(!status.ready || !timestamp) && (
        <p role="alert" className="text-amber-800 dark:text-amber-300">
          {status.message || "No hay una actualización vigente."}
        </p>
      )}
    </div>
  )
}

function rowStatus(row: Etiquetas2ProductRow) {
  return hasDualPrices(row) ? statusLabel(row.status) : "Falta precio"
}

export default function Etiquetas2Page() {
  const barcodeRef = useRef<HTMLInputElement>(null)
  const fileRef = useRef<HTMLInputElement>(null)
  const busyRef = useRef(false)
  const statusRequest = useRef(0)
  const searchRequest = useRef(0)

  const focusBarcodeInput = useCallback(() => {
    requestAnimationFrame(() => {
      const el = barcodeRef.current
      if (!el) return
      el.focus()
      el.select()
    })
  }, [])

  const [companies, setCompanies] = useState<Company[]>([])
  const [companyId, setCompanyId] = useState("")
  const [liveLists, setLiveLists] = useState<PriceListRef[]>([])
  const [listsResolved, setListsResolved] = useState<Etiquetas2ResolvedLists | null>(
    null,
  )

  const [showProductType, setShowProductType] = useState(true)
  const [showBarcode, setShowBarcode] = useState(true)
  const [showPrices, setShowPrices] = useState(true)

  const [rows, setRows] = useState<Etiquetas2ProductRow[]>([])
  const [barcodeInput, setBarcodeInput] = useState("")
  const [searchInput, setSearchInput] = useState("")
  const [searchResults, setSearchResults] = useState<
    { barcode: string; name: string }[]
  >([])
  const [scanMessage, setScanMessage] = useState<string | null>(null)
  const [scanError, setScanError] = useState(false)
  const [loading, setLoading] = useState(false)
  const [previewOpen, setPreviewOpen] = useState(false)
  const [pdfLoading, setPdfLoading] = useState(false)
  const [pdfNotice, setPdfNotice] = useState<string | null>(null)
  const [prices, setPrices] = useState<LabelPriceStatus[]>([])
  const busy = loading || pdfLoading

  const cid = parseInt(companyId, 10)
  const configReady = Boolean(listsResolved?.configured)
  const normalListId = listsResolved?.normal?.id ?? null
  const socioListId = listsResolved?.socio?.id ?? null

  const activeCompany = useMemo(
    () => companies.find((c) => c.company_id === cid),
    [companies, cid],
  )
  const activeCompanyName =
    activeCompany?.name ?? getStoredCompanyName() ?? "—"

  const totalLabels = rows.reduce((s, r) => s + r.quantity, 0)
  const estimatedPages = estimateSocioLabelPages(totalLabels)
  const previewReady = rows.length > 0 && rows.every(hasDualPrices)

  useEffect(() => {
    let cancelled = false
    getCompanies()
      .then((list) => {
        if (cancelled) return
        setCompanies(list)
        const stored = getStoredCompanyId()
        const defaultId =
          list.find((c) => c.company_id === stored)?.company_id ??
          list[0]?.company_id
        if (defaultId != null) setCompanyId(String(defaultId))
      })
      .catch(() => { if (!cancelled) setCompanies([]) })
    return () => { cancelled = true }
  }, [])

  useEffect(() => {
    if (!companyId || !Number.isFinite(cid) || cid < 1) {
      setLiveLists([])
      setListsResolved(null)
      return
    }
    const company = companies.find((c) => c.company_id === cid)
    const companyName = company?.name ?? getStoredCompanyName() ?? ""

    let cancelled = false
    getPriceLists(cid)
      .then((lists) => {
        if (cancelled) return
        setLiveLists(lists)
        setListsResolved(resolveEtiquetas2PriceLists(cid, companyName, lists))
      })
      .catch(() => {
        if (cancelled) return
        setLiveLists([])
        setListsResolved({
          configured: false,
          pendingReason: "CONFIGURACIÓN DE LISTAS PENDIENTE",
          normal: null,
          socio: null,
          wow: null,
          staticLists: null,
        })
      })
    return () => { cancelled = true }
  }, [companyId, cid, companies])

  const checkPrices = useCallback(async () => {
    if (!configReady || normalListId == null || socioListId == null) return false
    const request = ++statusRequest.current
    const current = await Promise.all([normalListId, socioListId].map(async (listId) => {
      try {
        return await getLabelPriceStatus(cid, listId)
      } catch {
        return {
          updated_at: null, ready: false, source: "",
          message: "No se pudo verificar la lista. Intente de nuevo.",
        }
      }
    }))
    if (request !== statusRequest.current) return false
    setPrices(current)
    return current.every((status) => status.ready === true && Boolean(statusTimestamp(status)))
  }, [cid, configReady, normalListId, socioListId])

  useEffect(() => {
    void checkPrices()
    return () => { statusRequest.current++ }
  }, [checkPrices])

  const changeCompany = (value: string) => {
    if (busyRef.current || value === companyId) return
    if (rows.length && !window.confirm("Cambiar de empresa vaciará la cola de etiquetas. ¿Continuar?")) return
    statusRequest.current++
    searchRequest.current++
    setListsResolved(null)
    setLiveLists([])
    setPrices([])
    setRows([])
    setBarcodeInput("")
    setSearchInput("")
    setSearchResults([])
    setScanMessage(null)
    setPdfNotice(null)
    setPreviewOpen(false)
    setCompanyId(value)
  }

  useEffect(() => {
    focusBarcodeInput()
  }, [focusBarcodeInput])

  const addRow = useCallback((row: Etiquetas2ProductRow) => {
    setRows((prev) => {
      const existing = prev.find((r) => r.variantId === row.variantId)
      if (existing) {
        return prev.map((r) =>
          r.variantId === row.variantId
            ? { ...row, id: r.id, quantity: r.quantity + row.quantity }
            : r,
        )
      }
      return [...prev, row]
    })
  }, [])

  const handleScan = useCallback(async () => {
    if (busyRef.current) return
    const bc = barcodeInput.trim()
    if (!bc) return
    if (!configReady || normalListId == null || socioListId == null) {
      setScanMessage("CONFIGURACIÓN DE LISTAS PENDIENTE")
      setScanError(true)
      focusBarcodeInput()
      return
    }
    busyRef.current = true
    setPdfNotice(null)
    setBarcodeInput("")
    setScanMessage(null)
    setScanError(false)
    setLoading(true)
    try {
      const product = await lookupDualLabelProduct(
        cid,
        normalListId,
        socioListId,
        bc,
      )
      if (!product) {
        setScanMessage(`No encontrado: ${bc}`)
        setScanError(true)
      } else {
        addRow(product)
        setScanMessage(
          `${product.displayName} · ${rowStatus(product)}`,
        )
        setScanError(!hasDualPrices(product) || product.status !== "OK")
      }
    } catch (e) {
      setScanMessage(e instanceof Error ? e.message : "Error al buscar producto")
      setScanError(true)
    } finally {
      setLoading(false)
      busyRef.current = false
      focusBarcodeInput()
    }
  }, [
    barcodeInput,
    configReady,
    normalListId,
    socioListId,
    cid,
    addRow,
    focusBarcodeInput,
  ])

  const handleSearch = useCallback(async () => {
    const request = ++searchRequest.current
    const term = searchInput.trim()
    if (term.length < 2) {
      setSearchResults([])
      return
    }
    try {
      const res = await getProductsMaster({ search: term, limit: 8 })
      if (request !== searchRequest.current) return
      setSearchResults(
        res.items.map((it) => ({
          barcode: it.barcode,
          name: [it.product_name, it.variant_name].filter(Boolean).join(" "),
        })),
      )
    } catch {
      if (request === searchRequest.current) setSearchResults([])
    }
  }, [searchInput])

  const pickSearchResult = useCallback(
    async (barcode: string) => {
      if (busyRef.current) return
      searchRequest.current++
      setSearchInput("")
      setSearchResults([])
      if (!configReady || normalListId == null || socioListId == null) {
        setScanMessage("CONFIGURACIÓN DE LISTAS PENDIENTE")
        setScanError(true)
        return
      }
      busyRef.current = true
      setLoading(true)
      setPdfNotice(null)
      try {
        const product = await lookupDualLabelProduct(
          cid,
          normalListId,
          socioListId,
          barcode,
        )
        if (!product) {
          setScanMessage(`No encontrado: ${barcode}`)
          setScanError(true)
        } else {
          addRow(product)
          setScanMessage(`${product.displayName} · ${rowStatus(product)}`)
          setScanError(!hasDualPrices(product) || product.status !== "OK")
        }
      } catch (e) {
        setScanMessage(e instanceof Error ? e.message : "Error al buscar producto")
        setScanError(true)
      } finally {
        busyRef.current = false
        setLoading(false)
        focusBarcodeInput()
      }
    },
    [configReady, normalListId, socioListId, cid, addRow, focusBarcodeInput],
  )

  const handleExcel = useCallback(
    async (file: File) => {
      if (busyRef.current) return
      if (!configReady || normalListId == null || socioListId == null) {
        setScanMessage("CONFIGURACIÓN DE LISTAS PENDIENTE")
        setScanError(true)
        return
      }
      busyRef.current = true
      setLoading(true)
      setPdfNotice(null)
      setScanMessage(null)
      try {
        const parsed = parseEtiquetasExcel(await file.arrayBuffer())
        if (parsed.rows.length === 0) {
          setScanMessage("Excel sin códigos válidos")
          setScanError(true)
          return
        }
        const merged = mergeEtiquetasExcelRows(parsed.rows)
        const { resolved, errors } = await resolveDualLabelProductsBatch(
          cid,
          normalListId,
          socioListId,
          merged,
        )
        for (const row of resolved) addRow(row)
        const errN = errors.length
        setScanMessage(
          `Excel: ${resolved.length} productos` +
            (errN ? ` · ${errN} con error` : ""),
        )
        setScanError(errN > 0)
      } catch (e) {
        setScanMessage(e instanceof Error ? e.message : "Error al leer Excel")
        setScanError(true)
      } finally {
        busyRef.current = false
        setLoading(false)
        if (fileRef.current) fileRef.current.value = ""
        focusBarcodeInput()
      }
    },
    [
      configReady,
      normalListId,
      socioListId,
      cid,
      addRow,
      focusBarcodeInput,
    ],
  )

  const updateQty = (id: string, quantity: number) => {
    setRows((prev) =>
      prev.map((r) =>
        r.id === id ? { ...r, quantity: Math.max(1, quantity) } : r,
      ),
    )
  }

  const removeRow = (id: string) => {
    setRows((prev) => prev.filter((r) => r.id !== id))
    setPdfNotice(null)
  }

  const clearQueue = () => {
    setRows([])
    setPdfNotice(null)
  }

  const handlePdf = async () => {
    if (busyRef.current || !configReady || !rows.length || normalListId == null || socioListId == null) return
    busyRef.current = true
    setPdfNotice(null)
    setPdfLoading(true)
    try {
      if (!(await checkPrices())) {
        setPdfNotice("No se pudo confirmar la vigencia de ambas listas. Revise la configuración y vuelva a intentarlo.")
        return
      }
      const request = statusRequest.current
      const { resolved, errors } = await resolveDualLabelProductsBatch(
        cid, normalListId, socioListId, rows.map(({ barcode }) => ({ barcode, quantity: 1 })),
      )
      if (request !== statusRequest.current) return
      if (errors.length) {
        throw new Error(`Revise el código ${errors[0].barcode}. ${errors[0].error}`)
      }
      const { refreshed, changed } = revalidateDualLabelRows(rows, resolved)
      setRows(refreshed)
      if (changed.length) {
        const names = changed.length === 1 ? changed[0] : `${changed.length} productos`
        setPdfNotice(`Se actualizaron los precios de ${names}. Revise la cola y vuelva a generar el PDF.`)
        return
      }
      const items: SocioLabelPrintItem[] = refreshed.map((r) => ({
        barcode: r.barcode,
        productType: r.productType,
        productName: r.productName,
        variantName: r.variantName,
        normalPrice: r.normalPrice,
        socioPrice: r.socioPrice,
        quantity: r.quantity,
      }))
      await generateSocioLabelsPdf(items, {
        showProductType,
        showBarcode,
        showPrices,
      })
    } catch (e) {
      setPdfNotice(e instanceof Error ? e.message : "Error al generar PDF")
    } finally {
      busyRef.current = false
      setPdfLoading(false)
    }
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-start justify-between gap-4 border-b border-lq-line pb-5">
        <div>
          <p className="text-xs font-medium uppercase tracking-[0.14em] text-lq-faint">
            Sucursales · Etiquetas
          </p>
          <div className="mt-1 flex items-center gap-2">
            <Users className="h-6 w-6 text-primary" />
            <h1 className="text-[28px] font-semibold leading-8 tracking-[-0.02em] text-lq-ink sm:text-[32px] sm:leading-9">
              Etiquetas Socios (Beta)
            </h1>
          </div>
          <p className="mt-1.5 text-sm leading-6 text-lq-muted">
            Precio Normal + Precio Socio · el generador clásico sigue en{" "}
            <a href="/sucursales/etiquetas" className="underline">
              /sucursales/etiquetas
            </a>
          </p>
        </div>
        <img
          src={QUILLOTANA_LOGO_GRUPO_URL}
          alt="Quillotana"
          className="h-10 w-auto object-contain"
        />
      </div>

      <div className="grid gap-4 lg:grid-cols-3">
        <Card className="lg:col-span-1">
          <CardHeader>
            <CardTitle>Configuración</CardTitle>
          </CardHeader>
          <CardContent className="space-y-4">
            <div className="space-y-2">
              <Label>Empresa activa</Label>
              <Select value={companyId} onValueChange={changeCompany} disabled={busy}>
                <SelectTrigger>
                  <SelectValue placeholder="Seleccionar empresa" />
                </SelectTrigger>
                <SelectContent>
                  {companies.map((c) => (
                    <SelectItem key={c.company_id} value={String(c.company_id)}>
                      {c.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
              <p className="text-xs text-muted-foreground">{activeCompanyName}</p>
            </div>

            <div className="rounded-lg border bg-muted/30 p-3 space-y-1">
              <p className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                Precio Normal
              </p>
              <p className="text-sm font-medium">
                {listsResolved?.normal?.name ?? "—"}
              </p>
              {listsResolved?.normal && (
                <p className="text-xs text-muted-foreground">
                  Lista ID {listsResolved.normal.id}
                </p>
              )}
              {configReady && <PriceStatus status={prices[0]} />}
            </div>

            <div className="rounded-lg border border-[#005AA8]/40 bg-[#E6F2FF]/50 p-3 space-y-1 dark:border-[#005AA8]/60 dark:bg-[#005AA8]/15">
              <p className="text-xs font-semibold uppercase tracking-wide text-[#005AA8] dark:text-[#8FC3F0]">
                Precio Socio
              </p>
              <p className="text-sm font-medium">
                {listsResolved?.socio?.name ?? "—"}
              </p>
              {listsResolved?.socio?.provisional && (
                <p className="text-xs font-medium text-amber-700">
                  Provisional para pruebas
                </p>
              )}
              {listsResolved?.socio && (
                <p className="text-xs text-muted-foreground">
                  Lista ID {listsResolved.socio.id}
                </p>
              )}
              {configReady && <PriceStatus status={prices[1]} />}
            </div>

            {!configReady && (
              <div className="flex items-start gap-2 rounded-md border border-amber-300 bg-amber-50 p-3 text-sm text-amber-900">
                <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
                <div>
                  <p className="font-semibold">
                    CONFIGURACIÓN DE LISTAS PENDIENTE
                  </p>
                  <p className="text-xs mt-1">
                    {listsResolved?.pendingReason ||
                      "Defina Normal/Socio para esta empresa en etiquetas2-price-lists.ts"}
                  </p>
                  {liveLists.length > 0 && (
                    <p className="text-xs mt-2 text-muted-foreground">
                      Listas disponibles:{" "}
                      {liveLists.map((l) => `${l.name} (${l.id})`).join(", ")}
                    </p>
                  )}
                </div>
              </div>
            )}

            <div className="space-y-2 border-t pt-3">
              <p className="text-sm font-medium">Formato</p>
              <div className="rounded-md border p-3 text-sm">
                <p className="font-semibold">{SOCIO_ESTANDAR_FORMAT.label}</p>
                <p className="text-xs text-muted-foreground">
                  {SOCIO_ESTANDAR_FORMAT.description}
                </p>
              </div>
            </div>

            <div className="space-y-3 border-t pt-3">
              <div className="flex items-center justify-between">
                <Label htmlFor="show-type">Categoría</Label>
                <Switch
                  id="show-type"
                  disabled={pdfLoading}
                  checked={showProductType}
                  onCheckedChange={setShowProductType}
                />
              </div>
              <div className="flex items-center justify-between">
                <Label htmlFor="show-bc">Código (Cód:)</Label>
                <Switch
                  id="show-bc"
                  disabled={pdfLoading}
                  checked={showBarcode}
                  onCheckedChange={setShowBarcode}
                />
              </div>
              <div className="flex items-center justify-between">
                <Label htmlFor="show-price">Precios</Label>
                <Switch
                  id="show-price"
                  disabled={pdfLoading}
                  checked={showPrices}
                  onCheckedChange={setShowPrices}
                />
              </div>
            </div>
          </CardContent>
        </Card>

        <Card className="lg:col-span-2">
          <CardHeader>
            <CardTitle>Agregar productos</CardTitle>
          </CardHeader>
          <CardContent className="space-y-4">
            <div className="flex flex-wrap gap-2">
              <Input
                ref={barcodeRef}
                placeholder="Escanear o escribir código de barras"
                value={barcodeInput}
                disabled={!configReady || busy}
                onChange={(e) => setBarcodeInput(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault()
                    void handleScan()
                  }
                }}
                className="min-w-[220px] flex-1"
              />
              <Button
                onClick={() => void handleScan()}
                disabled={!configReady || busy}
              >
                {loading ? (
                  <Loader2 className="h-4 w-4 animate-spin" />
                ) : (
                  <ScanLine className="h-4 w-4" />
                )}
                <span className="ml-2">Agregar</span>
              </Button>
            </div>

            <div className="flex flex-wrap gap-2">
              <Input
                placeholder="Buscar por nombre…"
                value={searchInput}
                onChange={(e) => {
                  searchRequest.current++
                  setSearchResults([])
                  setSearchInput(e.target.value)
                }}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault()
                    void handleSearch()
                  }
                }}
                className="min-w-[220px] flex-1"
                disabled={!configReady || busy}
              />
              <Button
                variant="secondary"
                onClick={() => void handleSearch()}
                disabled={!configReady || busy}
              >
                <Search className="h-4 w-4" />
              </Button>
              <Button
                variant="outline"
                onClick={() => downloadEtiquetasExcelTemplate()}
              >
                <Download className="mr-2 h-4 w-4" />
                Plantilla
              </Button>
              <Button
                variant="outline"
                disabled={!configReady || busy}
                onClick={() => fileRef.current?.click()}
              >
                <Upload className="mr-2 h-4 w-4" />
                Excel
              </Button>
              <input
                ref={fileRef}
                type="file"
                accept=".xlsx,.xls"
                className="hidden"
                onChange={(e) => {
                  const f = e.target.files?.[0]
                  if (f) void handleExcel(f)
                }}
              />
            </div>

            {searchResults.length > 0 && (
              <ul className="rounded-md border divide-y max-h-40 overflow-auto text-sm">
                {searchResults.map((r) => (
                  <li key={r.barcode}>
                    <button
                      type="button"
                      disabled={busy}
                      className="w-full px-3 py-2 text-left hover:bg-muted"
                      onClick={() => void pickSearchResult(r.barcode)}
                    >
                      {r.name}
                      <span className="ml-2 text-xs text-muted-foreground">
                        {r.barcode}
                      </span>
                    </button>
                  </li>
                ))}
              </ul>
            )}

            {scanMessage && (
              <p
                className={`text-sm ${scanError ? "text-red-600" : "text-emerald-700"}`}
              >
                {scanMessage}
              </p>
            )}
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader className="flex flex-row items-center justify-between space-y-0">
          <div>
            <CardTitle>Cola / previsualización</CardTitle>
            <p className="text-sm text-muted-foreground mt-1">
              {totalLabels} etiquetas · ~{estimatedPages} hoja(s) carta ·{" "}
              {SOCIO_ESTANDAR_FORMAT.perPage}/página
            </p>
          </div>
          <div className="flex flex-wrap gap-2">
            <Button
              variant="outline"
              disabled={busy || rows.length === 0}
              onClick={clearQueue}
            >
              <Trash2 className="mr-2 h-4 w-4" />
              Vaciar
            </Button>
            <Button
              variant="secondary"
              disabled={busy || !previewReady}
              onClick={() => setPreviewOpen(true)}
            >
              <FileText className="mr-2 h-4 w-4" />
              Vista previa
            </Button>
            <Button
              disabled={!configReady || rows.length === 0 || busy}
              onClick={() => void handlePdf()}
            >
              {pdfLoading ? (
                <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              ) : (
                <Printer className="mr-2 h-4 w-4" />
              )}
              Generar PDF Socio
            </Button>
          </div>
        </CardHeader>
        <CardContent>
          {pdfNotice && (
            <p role="alert" className="mb-3 rounded-md border border-amber-300 bg-amber-50 p-3 text-sm text-amber-900">
              {pdfNotice}
            </p>
          )}
          {rows.length === 0 ? (
            <p className="text-sm text-muted-foreground py-8 text-center">
              Sin productos en cola
            </p>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b text-left text-muted-foreground">
                    <th className="pb-2 pr-2">Producto</th>
                    <th className="pb-2 pr-2 text-right">Precio Normal</th>
                    <th className="pb-2 pr-2 text-right">Precio Socio</th>
                    <th className="pb-2 pr-2 text-center">Estado</th>
                    <th className="pb-2 pr-2 text-center">Cant.</th>
                    <th className="pb-2" />
                  </tr>
                </thead>
                <tbody>
                  {rows.map((r) => (
                    <tr key={r.id} className="border-b last:border-0">
                      <td className="py-2 pr-2">
                        <div className="font-medium">{r.displayName}</div>
                        <div className="text-xs text-muted-foreground">
                          {r.barcode}
                        </div>
                      </td>
                      <td className="py-2 pr-2 text-right tabular-nums">
                        {formatCurrency(r.normalPrice)}
                      </td>
                      <td className="py-2 pr-2 text-right tabular-nums font-semibold text-[#005AA8] dark:text-[#8FC3F0]">
                        {formatCurrency(r.socioPrice)}
                      </td>
                      <td className="py-2 pr-2 text-center">
                        <span
                          className={`inline-flex rounded-full px-2 py-0.5 text-xs font-medium ${hasDualPrices(r) ? statusBadgeClass(r.status) : "bg-red-100 text-red-800"}`}
                        >
                          {rowStatus(r)}
                        </span>
                      </td>
                      <td className="py-2 pr-2 text-center">
                        <Input
                          type="number"
                          disabled={busy}
                          min={1}
                          className="h-8 w-16 mx-auto text-center"
                          value={r.quantity}
                          onChange={(e) =>
                            updateQty(r.id, parseInt(e.target.value, 10) || 1)
                          }
                        />
                      </td>
                      <td className="py-2">
                        <Button
                          variant="ghost"
                          disabled={busy}
                          size="icon"
                          onClick={() => removeRow(r.id)}
                        >
                          <Trash2 className="h-4 w-4" />
                        </Button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </CardContent>
      </Card>

      <Dialog open={previewOpen} onOpenChange={setPreviewOpen}>
        <DialogContent className="max-w-4xl max-h-[90vh] overflow-y-auto">
          <DialogHeader>
            <DialogTitle>Vista previa · Socio Estándar 10×4 cm</DialogTitle>
            <DialogDescription>
              Look retail + PPUM · {SOCIO_ESTANDAR_FORMAT.perPage} etiquetas/hoja ·
              coherente con el PDF · sin barcode gráfico.
            </DialogDescription>
          </DialogHeader>
          <div className="grid gap-4 sm:grid-cols-1 md:grid-cols-2">
            {rows.slice(0, 6).map((r) => {
              const presentation =
                r.variantName &&
                r.variantName.trim().toLowerCase() !==
                  r.productName.trim().toLowerCase()
                  ? r.variantName.trim()
                  : ""
              const normalPpum = resolvePpumLabel(
                r.normalPrice,
                r.productName,
                r.variantName,
              )
              const socioPpum = resolvePpumLabel(
                r.socioPrice,
                r.productName,
                r.variantName,
              )
              return (
              <div
                key={r.id}
                className="overflow-hidden rounded-md border border-neutral-200/90 bg-card"
                style={{ aspectRatio: "10 / 4" }}
              >
                <div className="flex h-full flex-col">
                  {/* Producto ~33% */}
                  <div
                    className="flex items-start gap-2.5 px-3 pt-2 pb-0.5"
                    style={{ flex: "0 0 33%" }}
                  >
                    <img
                      src={QUILLOTANA_LOGO_GRUPO_URL}
                      alt=""
                      className="mt-0.5 h-[38px] w-auto shrink-0 object-contain"
                    />
                    <div className="min-w-0 flex-1 overflow-hidden text-left">
                      {showProductType && r.productType && (
                        <p className="truncate text-[8px] font-medium uppercase leading-tight tracking-[0.06em] text-neutral-400">
                          {r.productType}
                        </p>
                      )}
                      <p className="mt-0.5 line-clamp-2 text-[12.5px] font-bold leading-[1.15] tracking-tight text-neutral-900">
                        {r.productName}
                      </p>
                      {presentation && (
                        <p className="mt-0.5 truncate text-[9.5px] leading-tight text-neutral-500">
                          {presentation}
                        </p>
                      )}
                    </div>
                  </div>

                  {/* Precios + PPUM ~50% — 40/60 */}
                  {showPrices && (
                    <div
                      className="grid grid-cols-[40%_60%] items-stretch px-1"
                      style={{ flex: "0 0 50%" }}
                    >
                      <div className="flex flex-col justify-center px-2.5 py-1">
                        <p className="text-[7.5px] font-medium uppercase tracking-[0.08em] text-neutral-400">
                          Precio Normal
                        </p>
                        <p className="mt-0.5 text-[17px] font-bold tabular-nums leading-none tracking-tight text-neutral-900">
                          {formatCurrency(r.normalPrice)}
                        </p>
                        <p className="mt-1 truncate text-[8.5px] leading-tight text-neutral-500">
                          {normalPpum}
                        </p>
                      </div>
                      <div className="flex items-center justify-center px-1.5 py-1">
                        <div className="flex w-full flex-col items-center justify-center rounded-md bg-[#F4F9FD] px-2 py-1.5">
                          <span className="rounded-full bg-[#005AA8] px-2.5 py-[3px] text-[7.5px] font-bold uppercase tracking-[0.06em] text-white">
                            Socio Quillotana
                          </span>
                          <p className="mt-1 text-[20px] font-bold tabular-nums leading-none tracking-tight text-[#005AA8]">
                            {formatCurrency(r.socioPrice)}
                          </p>
                          <p className="mt-1 truncate text-[8.5px] leading-tight text-[#466E96]">
                            {socioPpum}
                          </p>
                        </div>
                      </div>
                    </div>
                  )}

                  {/* Código textual */}
                  {showBarcode && (
                    <div
                      className="flex items-end justify-end px-3 pb-1.5"
                      style={{ flex: "1 1 auto" }}
                    >
                      <p className="text-[9px] tracking-wide text-neutral-500">
                        Cód: {r.barcode}
                      </p>
                    </div>
                  )}
                </div>
              </div>
              )
            })}
          </div>
          <DialogFooter>
            <Button variant="outline" onClick={() => setPreviewOpen(false)}>
              Cerrar
            </Button>
            <Button
              disabled={busy || !configReady || !previewReady}
              onClick={() => {
                setPreviewOpen(false)
                void handlePdf()
              }}
            >
              Generar PDF
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  )
}
