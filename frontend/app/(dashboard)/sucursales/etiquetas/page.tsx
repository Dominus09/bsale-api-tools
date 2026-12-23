"use client"

import { useCallback, useContext, useEffect, useMemo, useRef, useState } from "react"
import { useSearchParams } from "next/navigation"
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
import { RadioGroup, RadioGroupItem } from "@/components/ui/radio-group"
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
  Package,
  Tag,
  Upload,
  Search,
  Loader2,
  AlertCircle,
  Download,
} from "lucide-react"
import {
  downloadEtiquetasExcelTemplate,
  downloadPriceListExcel,
  mergeEtiquetasExcelRows,
  parseEtiquetasExcel,
  priceListExcelFileName,
} from "@/lib/etiquetas-excel"
import {
  getCompanies,
  getLabelPriceStatus,
  getPriceListExport,
  getPriceLists,
  searchLabelProducts,
  getStoredCompanyId,
  getStoredCompanyName,
  lookupLabelProduct,
  resolveLabelProductsBatch,
  type Company,
  type LabelPriceStatus,
  type LabelProductResolved,
  type PriceListRef,
} from "@/lib/api"
import {
  estimateLabelPages,
  generateLabelsPdf,
  LABEL_FORMATS,
  type LabelFormat,
} from "@/lib/sucursales-labels-pdf"
import { QUILLOTANA_LOGO_GRUPO_URL } from "@/lib/quillotana-brand"
import { resolveEtiquetasPriceList } from "@/lib/etiquetas-price-list-map"
import { labelPrintItem, revalidateLabels, statusTimestamp, type LabelRow } from "@/lib/etiquetas-revalidate"
import { SUPERMARKET_COMPANY, SUPERMARKET_LIST } from "@/lib/label-access"
import { LabelsOnlyContext } from "@/lib/use-auth-me"
import { markPromotionLabelGenerated } from "@/lib/promotion-labels-bridge"

function formatCurrency(value: number | null) {
  if (value == null) return "Sin precio"
  return new Intl.NumberFormat("es-CL", {
    style: "currency",
    currency: "CLP",
    maximumFractionDigits: 0,
  }).format(value)
}

function resolvedToRow(p: LabelProductResolved, companyId: number, quantity = 1): LabelRow {
  return {
    companyId,
    priceListId: p.price_list_id,
    id: `${p.variant_id}-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
    variantId: p.variant_id,
    barcode: p.barcode,
    productType: p.product_type || "",
    productName: p.product_name,
    variantName: p.variant_name || "",
    displayName: p.display_name,
    price: p.price,
    salePrice: null,
    regularPrice: null,
    quantity,
    isOffer: false,
  }
}

type ExcelImportReview = {
  fileName: string
  totalRead: number
  duplicates: { barcode: string; count: number }[]
  notFound: {
    readBarcode: string
    quantity: number
    triedBarcodes: string[]
    error: string
  }[]
  resolved: (LabelProductResolved & { quantity: number })[]
  barcodeMappings: { read: string; matched: string }[]
}

export default function EtiquetasPage() {
  const params = useSearchParams()
  const labelsOnly = useContext(LabelsOnlyContext)
  return <EtiquetasEditor key={labelsOnly ? "etiquetas" : params.toString()} labelsOnly={labelsOnly} />
}

function EtiquetasEditor({ labelsOnly }: { labelsOnly: boolean }) {
  const searchParams = useSearchParams()
  const scope = useRef(0)
  const searchRequest = useRef(0)
  const pdfLock = useRef(false)
  const promotionPrefillDone = useRef(false)
  const barcodeRef = useRef<HTMLInputElement>(null)
  const fileRef = useRef<HTMLInputElement>(null)
  const scanLockRef = useRef(false)

  const focusBarcodeInput = useCallback(() => {
    requestAnimationFrame(() => {
      const el = barcodeRef.current
      if (!el) return
      el.focus()
      el.select()
    })
  }, [])

  const [companies, setCompanies] = useState<Company[]>(labelsOnly ? [SUPERMARKET_COMPANY] : [])
  const [companyId, setCompanyId] = useState(labelsOnly ? String(SUPERMARKET_COMPANY.company_id) : "")
  const [priceLists, setPriceLists] = useState<PriceListRef[]>(labelsOnly ? [SUPERMARKET_LIST] : [])
  const [priceListId, setPriceListId] = useState(labelsOnly ? String(SUPERMARKET_LIST.id) : "")
  const [autoPriceList, setAutoPriceList] = useState(labelsOnly)
  const [appliedPriceListName, setAppliedPriceListName] = useState("")
  const [priceListWarning, setPriceListWarning] = useState<string | null>(null)
  const [labelFormat, setLabelFormat] = useState<LabelFormat>("B")
  const editableOffers = labelFormat === "C" && !labelsOnly

  const [showProductType, setShowProductType] = useState(true)
  const [showBarcode, setShowBarcode] = useState(true)
  const [showPrice, setShowPrice] = useState(true)

  const [rows, setRows] = useState<LabelRow[]>([])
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
  const [excelReviewOpen, setExcelReviewOpen] = useState(false)
  const [excelReview, setExcelReview] = useState<ExcelImportReview | null>(null)
  const [priceListExportLoading, setPriceListExportLoading] = useState(false)
  const [priceStatus, setPriceStatus] = useState<LabelPriceStatus | null>(null)
  const [printWarning, setPrintWarning] = useState<string | null>(null)

  const cid = parseInt(companyId, 10)
  const plid = parseInt(priceListId, 10)
  const configReady = Number.isFinite(cid) && cid > 0 && Number.isFinite(plid) && plid > 0
  const statusTime = statusTimestamp(priceStatus)
  const pricesReady = configReady && priceStatus?.ready === true && Boolean(statusTime)
  const busy = loading || pdfLoading || priceListExportLoading
  const canPrint = pricesReady && !busy && rows.length > 0

  const refreshStatus = useCallback(async () => {
    if (!configReady) return false
    const request = scope.current
    setPriceStatus(null)
    try {
      const result = await getLabelPriceStatus(cid, plid)
      if (request !== scope.current) return false
      setPriceStatus(result)
      return result.ready === true && Boolean(statusTimestamp(result))
    } catch (e) {
      if (request === scope.current) {
        setPriceStatus({
          ready: false,
          source: "",
          updated_at: null,
          message: e instanceof Error ? e.message : "No se pudo validar la lista de precios.",
        })
      }
      return false
    }
  }, [configReady, cid, plid])

  useEffect(() => {
    void refreshStatus()
    return () => { scope.current += 1 }
  }, [refreshStatus])

  function resetQueue() {
    if (labelsOnly || busy) return false
    if (rows.length && !window.confirm("Cambiar de empresa o lista vaciará la cola de etiquetas. ¿Continuar?")) return false
    scope.current += 1
    setRows([])
    setPreviewOpen(false)
    setExcelReviewOpen(false)
    setExcelReview(null)
    setPriceStatus(null)
    setPrintWarning(null)
    setScanMessage(null)
    setSearchInput("")
    setSearchResults([])
    setBarcodeInput("")
    return true
  }

  const activeCompany = useMemo(
    () => companies.find((c) => c.company_id === cid),
    [companies, cid],
  )
  const activeCompanyName =
    activeCompany?.name ?? getStoredCompanyName() ?? "—"

  const selectedPriceListName = useMemo(
    () => priceLists.find((pl) => pl.id === plid)?.name ?? appliedPriceListName,
    [priceLists, plid, appliedPriceListName],
  )

  const handleDownloadPriceList = useCallback(async () => {
    if (labelsOnly || !pricesReady || busy) return
    const request = scope.current
    setPriceListExportLoading(true)
    try {
      if (!(await refreshStatus())) return
      const exportRows = await getPriceListExport(cid, plid)
      if (request !== scope.current) return
      if (exportRows.length === 0) {
        setScanError(true)
        setScanMessage("La lista de precios no tiene registros para esta empresa")
        return
      }
      const listName =
        exportRows.find((r) => r.price_list_name)?.price_list_name ??
        (selectedPriceListName || `lista-${plid}`)
      downloadPriceListExcel(exportRows, priceListExcelFileName(activeCompanyName, listName))
    } catch (e) {
      setScanError(true)
      setScanMessage(
        e instanceof Error ? e.message : "No se pudo descargar la lista de precios",
      )
    } finally {
      setPriceListExportLoading(false)
    }
  }, [labelsOnly, pricesReady, busy, cid, plid, selectedPriceListName, activeCompanyName, refreshStatus])

  const totalLabels = rows.reduce((s, r) => s + r.quantity, 0)
  const estimatedPages = estimateLabelPages(totalLabels, labelFormat)

  useEffect(() => {
    if (labelsOnly) return
    let cancelled = false
    getCompanies()
      .then((list) => {
        if (cancelled) return
        setCompanies(list)
        const urlCompany = searchParams.get("company_id")
        const stored = getStoredCompanyId()
        const fromUrl = urlCompany ? parseInt(urlCompany, 10) : NaN
        const defaultId =
          Number.isFinite(fromUrl) && list.some((c) => c.company_id === fromUrl)
            ? fromUrl
            : list.find((c) => c.company_id === stored)?.company_id ?? list[0]?.company_id
        if (defaultId != null) setCompanyId(String(defaultId))
      })
      .catch(() => { if (!cancelled) setCompanies([]) })
    return () => { cancelled = true }
  }, [searchParams, labelsOnly])

  useEffect(() => {
    if (labelsOnly) return
    if (!companyId) {
      setPriceLists([])
      setPriceListId("")
      setAutoPriceList(false)
      setAppliedPriceListName("")
      setPriceListWarning(null)
      return
    }
    const company = companies.find((c) => String(c.company_id) === companyId)
    const companyName = company?.name ?? getStoredCompanyName() ?? ""

    let cancelled = false
    getPriceLists(cid)
      .then((lists) => {
        if (cancelled) return
        setPriceLists(lists)
        const resolved = resolveEtiquetasPriceList(companyName, lists)
        setPriceListId(resolved.auto ? resolved.priceListId : "")
        setAutoPriceList(resolved.auto)
        setAppliedPriceListName(resolved.priceListName)
        setPriceListWarning(resolved.warning)
      })
      .catch(() => {
        if (cancelled) return
        setPriceLists([])
        setPriceListId("")
        setAutoPriceList(false)
        setAppliedPriceListName("")
        setPriceListWarning("No se pudieron cargar las listas. Recargue la página.")
      })
    return () => { cancelled = true }
  }, [companyId, cid, companies, labelsOnly])

  useEffect(() => {
    focusBarcodeInput()
  }, [focusBarcodeInput])

  /** Prefill desde Promociones: snapshot congelado → cola de etiquetas formato C */
  useEffect(() => {
    if (labelsOnly || promotionPrefillDone.current) return
    if (searchParams.get("from") !== "promotion") return
    if (!pricesReady) return
    const company = searchParams.get("company_id")
    if (company && Number(company) !== cid) {
      setPrintWarning("La promoción corresponde a otra empresa. Revise la selección.")
      return
    }

    const barcode = (searchParams.get("barcode") || "").trim()
    if (!barcode) return

    const regularRaw = searchParams.get("regular_price")
    const saleRaw = searchParams.get("sale_price")
    const regular = regularRaw ? parseFloat(regularRaw) : NaN
    const sale = saleRaw ? parseFloat(saleRaw) : NaN
    const snapshotId = Number(searchParams.get("snapshot_id"))
    const formatParam = searchParams.get("format")

    const request = scope.current
    setLoading(true)
    promotionPrefillDone.current = true
    if (formatParam === "A" || formatParam === "B" || formatParam === "C") {
      setLabelFormat(formatParam)
    } else {
      setLabelFormat("C")
    }

    void lookupLabelProduct(cid, plid, barcode)
      .then((product) => {
        if (request !== scope.current) return
        if (!product) {
          setScanError(true)
          setScanMessage(`No se encontró el producto de la promoción (${barcode})`)
          return
        }
        const salePrice = Number.isFinite(sale) ? sale : null
        const regularPrice = Number.isFinite(regular) ? regular : null
        const row: LabelRow = {
          ...resolvedToRow(product, cid),
          isOffer: true,
          salePrice,
          regularPrice,
          promotionSnapshotId: Number.isSafeInteger(snapshotId) && snapshotId > 0 ? snapshotId : undefined,
        }
        setRows([row])
      })
      .catch((e) => {
        if (request !== scope.current) return
        setScanError(true)
        setScanMessage(e instanceof Error ? e.message : "No se pudo cargar el producto desde la promoción")
      })
      .finally(() => { if (request === scope.current) setLoading(false) })
  }, [searchParams, pricesReady, cid, plid, labelsOnly])

  const addResolved = useCallback(
    (product: LabelProductResolved, quantity = 1) => {
      setRows((prev) => {
        const existing = prev.find((r) => r.barcode === product.barcode)
        if (existing) {
          return prev.map((r) =>
            r.barcode === product.barcode
              ? { ...r, quantity: r.quantity + quantity }
              : r,
          )
        }
        return [...prev, resolvedToRow(product, cid, quantity)]
      })
    },
    [cid],
  )

  const handleScan = useCallback(async () => {
    if (scanLockRef.current || busy) return
    const bc = barcodeInput.trim()
    if (!bc) return
    if (!pricesReady) {
      setScanMessage("Verifique la lista de precios antes de agregar productos.")
      setScanError(true)
      focusBarcodeInput()
      return
    }
    const request = scope.current
    scanLockRef.current = true
    setBarcodeInput("")
    setScanMessage(null)
    setScanError(false)
    setLoading(true)
    try {
      const product = await lookupLabelProduct(cid, plid, bc)
      if (request !== scope.current) return
      if (!product) {
        setScanMessage(`No encontrado: ${bc}`)
        setScanError(true)
      } else {
        addResolved(product, 1)
        setScanMessage(product.display_name)
        setScanError(false)
      }
    } catch (e) {
      setScanMessage(e instanceof Error ? e.message : "Error al buscar producto")
      setScanError(true)
    } finally {
      setLoading(false)
      scanLockRef.current = false
      focusBarcodeInput()
    }
  }, [barcodeInput, pricesReady, busy, cid, plid, addResolved, focusBarcodeInput])

  const handleSearch = useCallback(async () => {
    const request = scope.current
    const search = ++searchRequest.current
    const term = searchInput.trim()
    if (!pricesReady || busy || term.length < 2) {
      setSearchResults([])
      return
    }
    try {
      const res = await searchLabelProducts(cid, plid, term)
      if (request !== scope.current || search !== searchRequest.current) return
      setSearchResults(
        res.items.map((it) => ({
          barcode: it.barcode,
          name: [it.product_name, it.variant_name].filter(Boolean).join(" "),
        })),
      )
    } catch (e) {
      if (request !== scope.current || search !== searchRequest.current) return
      setSearchResults([])
      setScanError(true)
      setScanMessage(e instanceof Error ? e.message : "No se pudo consultar la lista de precios.")
    }
  }, [searchInput, pricesReady, busy, cid, plid])

  const pickSearchResult = useCallback(
    async (barcode: string) => {
      if (!pricesReady || busy) return
      const request = scope.current
      setLoading(true)
      setSearchResults([])
      setSearchInput("")
      try {
        const product = await lookupLabelProduct(cid, plid, barcode)
        if (request !== scope.current) return
        if (product) {
          addResolved(product, 1)
          setScanMessage(product.display_name)
          setScanError(false)
        } else {
          setScanMessage("No encontrado")
          setScanError(true)
        }
      } catch (e) {
        setScanError(true)
        setScanMessage(e instanceof Error ? e.message : "Error al buscar producto")
      } finally {
        setLoading(false)
        focusBarcodeInput()
      }
    },
    [pricesReady, busy, cid, plid, addResolved, focusBarcodeInput],
  )

  const handleExcel = useCallback(
    async (file: File) => {
      if (!pricesReady || busy) return
      const request = scope.current
      setLoading(true)
      try {
        const buffer = await file.arrayBuffer()
        const parsed = parseEtiquetasExcel(buffer)
        if (parsed.rows.length === 0) {
          setScanMessage("Excel sin códigos válidos")
          setScanError(true)
          return
        }
        const merged = mergeEtiquetasExcelRows(parsed.rows)
        const { resolved, errors } = await resolveLabelProductsBatch(cid, plid, merged)
        if (request !== scope.current) return
        const qtyByBarcode = new Map(merged.map((m) => [m.barcode, m.quantity]))
        const barcodeMappings: { read: string; matched: string }[] = []
        for (const item of resolved) {
          const read = (item.read_barcode || item.barcode).trim()
          const matched = (item.matched_barcode || item.barcode).trim()
          if (read && matched && read !== matched) {
            barcodeMappings.push({ read, matched })
          }
          for (const extra of item.extra_read_barcodes ?? []) {
            const extraRead = extra.trim()
            if (extraRead && extraRead !== matched) {
              barcodeMappings.push({ read: extraRead, matched })
            }
          }
        }
        setExcelReview({
          fileName: file.name,
          totalRead: parsed.rows.length,
          duplicates: parsed.duplicates,
          notFound: errors.map((e) => ({
            readBarcode: e.read_barcode ?? e.barcode,
            quantity: qtyByBarcode.get(e.read_barcode ?? e.barcode) ?? 1,
            triedBarcodes: e.tried_barcodes ?? [e.barcode],
            error: e.error || "Producto no encontrado",
          })),
          resolved,
          barcodeMappings,
        })
        setExcelReviewOpen(true)
        setScanError(false)
        setScanMessage(null)
      } catch (e) {
        setScanMessage(e instanceof Error ? e.message : "Error al leer Excel")
        setScanError(true)
      } finally {
        setLoading(false)
        if (fileRef.current) fileRef.current.value = ""
      }
    },
    [pricesReady, busy, cid, plid],
  )

  const confirmExcelImport = useCallback(() => {
    if (!excelReview) return
    const { resolved, notFound, totalRead } = excelReview
    setRows((prev) => {
      let next = [...prev]
      for (const item of resolved) {
        const existing = next.find((r) => r.barcode === item.barcode)
        if (existing) {
          next = next.map((r) =>
            r.barcode === item.barcode
              ? { ...r, quantity: r.quantity + item.quantity }
              : r,
          )
        } else {
          next.push(resolvedToRow(item, cid, item.quantity))
        }
      }
      return next
    })
    setScanMessage(
      `${resolved.length} producto(s) agregado(s) de ${totalRead} código(s) leído(s)${
        notFound.length ? ` · ${notFound.length} no encontrado(s)` : ""
      }`,
    )
    setScanError(resolved.length === 0)
    setExcelReviewOpen(false)
    setExcelReview(null)
    focusBarcodeInput()
  }, [excelReview, focusBarcodeInput, cid])

  const printItems = rows.map((r) => labelPrintItem(r, labelFormat))

  const handleExportPdf = async () => {
    if (!canPrint || pdfLock.current) return
    const request = scope.current
    pdfLock.current = true
    setPrintWarning(null)
    setPdfLoading(true)
    try {
      if (!(await refreshStatus())) {
        setPreviewOpen(false)
        return
      }
      const { resolved, errors } = await resolveLabelProductsBatch(
        cid, plid, rows.map(({ barcode }) => ({ barcode, quantity: 1 })),
      )
      if (request !== scope.current) return
      if (errors.length) {
        throw new Error(`${errors[0].barcode} — ${errors[0].error}. Revise el código o retírelo de la cola.`)
      }
      const { refreshed, changed } = revalidateLabels(rows, resolved, cid, plid, labelFormat)
      setRows(refreshed)
      if (changed.length) {
        setPreviewOpen(false)
        setPrintWarning(`Se actualizaron precios de lista en la cola (${changed.length}). ${changed.slice(0, 3).join(", ")}${changed.length > 3 ? "…" : "."} Revise los cambios y vuelva a exportar.`)
        return
      }
      await generateLabelsPdf(refreshed.map((row) => labelPrintItem(row, labelFormat)), labelFormat, {
        showProductType,
        showBarcode,
        showPrice,
      })
      // Evitar marcar como impresa una promoción que quedó pendiente de validación.
      if (editableOffers && showPrice) {
        for (const row of refreshed) {
          if (row.isOffer && row.promotionSnapshotId) {
            try {
              markPromotionLabelGenerated(row.promotionSnapshotId)
            } catch {
              setPrintWarning("Se generó el PDF, pero el navegador no guardó el estado de la promoción.")
            }
          }
        }
      }
    } catch (e) {
      setPreviewOpen(false)
      setPrintWarning(e instanceof Error ? e.message : "No se pudo validar el PDF. Vuelva a intentarlo.")
    } finally {
      pdfLock.current = false
      setPdfLoading(false)
    }
  }

  const gridPreview = LABEL_FORMATS[labelFormat]

  return (
    <div className="space-y-6" inert={pdfLoading} aria-busy={pdfLoading}>
      {/* Graphite Premium 6.0 · encabezado unificado (sin tocar impresión) */}
      <div className="flex flex-col gap-4 border-b border-lq-line pb-5 sm:flex-row sm:items-start sm:justify-between">
        <div className="min-w-0">
          <p className="text-xs font-medium uppercase tracking-[0.14em] text-lq-faint">
            Sucursales · Etiquetas
          </p>
          <h1 className="mt-1 text-[28px] font-semibold leading-8 tracking-[-0.02em] text-lq-ink sm:text-[32px] sm:leading-9">
            Generador de Etiquetas
          </h1>
          <p className="mt-1.5 text-sm leading-6 text-lq-muted">
            Etiquetas imprimibles en hoja carta para sucursales
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button
            variant="outline"
            className="h-11 sm:h-9"
            onClick={() => setPreviewOpen(true)}
            disabled={!canPrint}
          >
            <FileText className="mr-2 h-4 w-4" />
            Vista previa
          </Button>
          <Button className="h-11 sm:h-9" onClick={handleExportPdf} disabled={!canPrint}>
            {pdfLoading ? (
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
            ) : (
              <Printer className="mr-2 h-4 w-4" />
            )}
            {pdfLoading ? "Validando precios…" : "Exportar PDF"}
          </Button>
        </div>
      </div>

      {printWarning && (
        <div role="alert" className="flex items-start gap-2 rounded-md border border-amber-300 bg-amber-50 px-3 py-2 text-sm text-amber-950">
          <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
          {printWarning}
        </div>
      )}
      <Card>
        <CardHeader>
          <CardTitle className="text-base">Configuración</CardTitle>
        </CardHeader>
        <CardContent className="grid gap-6 lg:grid-cols-2">
          <div className="grid gap-4 sm:grid-cols-2">
            <div className="space-y-2 sm:col-span-2">
              <Label>Empresa activa</Label>
              <Select
                value={companyId}
                disabled={busy || labelsOnly}
                onValueChange={(value) => {
                  if (value === companyId || !resetQueue()) return
                  setPriceListId("")
                  setPriceLists([])
                  setAutoPriceList(false)
                  setAppliedPriceListName("")
                  setPriceListWarning(null)
                  setCompanyId(value)
                }}
              >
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
            </div>

            <div className="space-y-2 sm:col-span-2">
              <Label>Lista de precios aplicada</Label>
              {autoPriceList ? (
                <div className="rounded-md border border-primary/25 bg-primary/5 px-3 py-2.5">
                  <p className="text-sm font-medium text-foreground">
                    {selectedPriceListName || "—"}
                  </p>
                  <p className="text-xs text-muted-foreground">
                    Asignada automáticamente para {activeCompanyName}
                  </p>
                </div>
              ) : (
                <Select
                  value={priceListId}
                  onValueChange={(v) => {
                    if (v === priceListId || !resetQueue()) return
                    setPriceListId(v)
                    const pl = priceLists.find((p) => String(p.id) === v)
                    setAppliedPriceListName(pl?.name ?? "")
                  }}
                  disabled={busy || !companyId || priceLists.length === 0}
                >
                  <SelectTrigger>
                    <SelectValue placeholder="Seleccionar lista de precios" />
                  </SelectTrigger>
                  <SelectContent>
                    {priceLists.map((pl) => (
                      <SelectItem key={pl.id} value={String(pl.id)}>
                        {pl.name}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              )}
              {priceListWarning && !priceListId && (
                <p className="flex items-start gap-1.5 text-xs text-amber-700">
                  <AlertCircle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                  {priceLists.length ? "Seleccione la lista de precios para esta empresa." : "No hay listas disponibles. Recargue la página."}
                </p>
              )}
              {configReady && (
                <div aria-live="polite" className="space-y-1 text-xs text-muted-foreground">
                  {!priceStatus ? (
                    <p>Consultando precios en Bsale…</p>
                  ) : (
                    <>
                      {statusTime && <p>Última actualización en Chile · {statusTime}</p>}
                      {!pricesReady && (
                        <div role="alert" className="rounded-md border border-amber-300 bg-amber-50 px-3 py-2 text-amber-950">
                          <p>{priceStatus.message || "No hay una actualización vigente para esta lista."}</p>
                          <p>La impresión queda pendiente hasta validar los precios.</p>
                          <Button variant="outline" size="sm" className="mt-2" disabled={busy} onClick={() => void refreshStatus()}>
                            Reintentar
                          </Button>
                        </div>
                      )}
                    </>
                  )}
                </div>
              )}
            </div>

            <div className="space-y-2 sm:col-span-2">
              <Label>Elementos visibles</Label>
              <div className="flex flex-wrap gap-4 text-sm">
                <label className="flex items-center gap-2">
                  <Switch checked={showProductType} onCheckedChange={setShowProductType} />
                  Categoría
                </label>
                <label className="flex items-center gap-2">
                  <Switch checked={showBarcode} onCheckedChange={setShowBarcode} />
                  Código barras
                </label>
                <label className="flex items-center gap-2">
                  <Switch checked={showPrice} onCheckedChange={setShowPrice} />
                  Precio
                </label>
              </div>
            </div>
          </div>

          <div className="space-y-3">
            <Label>Formato de impresión</Label>
            <RadioGroup
              value={labelFormat}
              onValueChange={(v) => setLabelFormat(v as LabelFormat)}
              className="grid gap-3"
            >
              {(Object.keys(LABEL_FORMATS) as LabelFormat[]).map((key) => {
                const f = LABEL_FORMATS[key]
                return (
                  <label
                    key={key}
                    className={`flex cursor-pointer items-start gap-3 rounded-lg border p-3 transition-colors ${
                      labelFormat === key
                        ? "border-primary bg-primary/5"
                        : "border-border hover:bg-muted/40"
                    }`}
                  >
                    <RadioGroupItem value={key} className="mt-0.5" />
                    <div>
                      <p className="font-medium">{f.shortLabel}</p>
                      <p className="text-xs text-muted-foreground">{f.description}</p>
                    </div>
                  </label>
                )
              })}
            </RadioGroup>
          </div>
        </CardContent>
      </Card>

      <div className="grid gap-4 md:grid-cols-3">
        <Card>
          <CardContent className="flex items-center gap-4 p-4">
            <div className="rounded-lg bg-blue-100 p-2">
              <Package className="h-5 w-5 text-blue-600" />
            </div>
            <div>
              <p className="text-2xl font-semibold">{rows.length}</p>
              <p className="text-sm text-muted-foreground">Productos</p>
            </div>
          </CardContent>
        </Card>
        <Card>
          <CardContent className="flex items-center gap-4 p-4">
            <div className="rounded-lg bg-green-100 p-2">
              <Tag className="h-5 w-5 text-green-600" />
            </div>
            <div>
              <p className="text-2xl font-semibold">{totalLabels}</p>
              <p className="text-sm text-muted-foreground">Etiquetas totales</p>
            </div>
          </CardContent>
        </Card>
        <Card>
          <CardContent className="flex items-center gap-4 p-4">
            <div className="rounded-lg bg-purple-100 p-2">
              <Printer className="h-5 w-5 text-purple-600" />
            </div>
            <div>
              <p className="text-2xl font-semibold">{estimatedPages}</p>
              <p className="text-sm text-muted-foreground">Hojas carta estimadas</p>
            </div>
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Escanear o buscar producto</CardTitle>
        </CardHeader>
        <CardContent className="space-y-4">
          <div className="flex flex-col gap-3 sm:flex-row sm:items-end">
            <div className="flex-1 space-y-2">
              <Label htmlFor="barcode-scan">Código de barras</Label>
              <Input
                id="barcode-scan"
                ref={barcodeRef}
                placeholder="Pistolee aquí y presione Enter"
                value={barcodeInput}
                onChange={(e) => setBarcodeInput(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault()
                    void handleScan()
                  }
                }}
                className="h-12 font-mono text-lg"
                autoComplete="off"
                autoFocus
              />
            </div>
            <Button size="lg" onClick={() => void handleScan()} disabled={busy || !pricesReady}>
              {loading ? (
                <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              ) : (
                <ScanLine className="mr-2 h-4 w-4" />
              )}
              Agregar
            </Button>
          </div>

          {scanMessage && (
            <div
              className={`flex items-center gap-2 rounded-md border px-3 py-2 text-sm ${
                scanError
                  ? "border-destructive/40 bg-destructive/5 text-destructive"
                  : "border-green-200 bg-green-50 text-green-800"
              }`}
            >
              {scanError ? <AlertCircle className="h-4 w-4 shrink-0" /> : null}
              {scanMessage}
            </div>
          )}

          <div className="flex flex-col gap-2 sm:flex-row sm:items-end">
            <div className="relative flex-1 space-y-2">
              <Label htmlFor="product-search">Buscar por nombre</Label>
              <div className="flex gap-2">
                <Input
                  id="product-search"
                  placeholder="Nombre del producto..."
                  value={searchInput}
                  onChange={(e) => {
                    searchRequest.current += 1
                    setSearchResults([])
                    setSearchInput(e.target.value)
                  }}
                  onKeyDown={(e) => e.key === "Enter" && void handleSearch()}
                />
                <Button type="button" variant="outline" disabled={busy || !pricesReady} onClick={() => void handleSearch()}>
                  <Search className="h-4 w-4" />
                </Button>
              </div>
              {searchResults.length > 0 && (
                <ul className="absolute z-10 mt-1 max-h-48 w-full overflow-auto rounded-md border bg-popover shadow-md">
                  {searchResults.map((r) => (
                    <li key={r.barcode}>
                      <button
                        type="button"
                        className="w-full px-3 py-2 text-left text-sm hover:bg-muted"
                        disabled={busy || !pricesReady}
                        onClick={() => void pickSearchResult(r.barcode)}
                      >
                        <span className="font-medium">{r.name}</span>
                        <span className="ml-2 font-mono text-xs text-muted-foreground">
                          {r.barcode}
                        </span>
                      </button>
                    </li>
                  ))}
                </ul>
              )}
            </div>
            <div className="flex flex-wrap gap-2">
              <input
                ref={fileRef}
                type="file"
                accept=".xlsx,.xls,.csv"
                className="hidden"
                onChange={(e) => {
                  const f = e.target.files?.[0]
                  if (f) void handleExcel(f)
                }}
              />
              <Button
                type="button"
                variant="outline"
                onClick={() => downloadEtiquetasExcelTemplate()}
              >
                <Download className="mr-2 h-4 w-4" />
                Descargar plantilla Excel
              </Button>
              {!labelsOnly && (
                <Button
                  type="button"
                  variant="outline"
                  onClick={() => void handleDownloadPriceList()}
                  disabled={busy || !pricesReady}
                >
                  {priceListExportLoading ? (
                    <Loader2 className="mr-2 h-4 w-4 animate-spin" />
                  ) : (
                    <Download className="mr-2 h-4 w-4" />
                  )}
                  Descargar lista de precios
                </Button>
              )}
              <Button
                type="button"
                variant="outline"
                onClick={() => fileRef.current?.click()}
                disabled={busy || !pricesReady}
              >
                <Upload className="mr-2 h-4 w-4" />
                Cargar Excel
              </Button>
            </div>
          </div>

          <div className="rounded-lg border bg-muted/30 p-4 text-sm">
            <p className="font-semibold">Formato esperado del Excel</p>
            <p className="text-muted-foreground mt-1">
              Columna obligatoria: <span className="font-mono text-foreground">codigo_barra</span>
              {" · "}
              Columna opcional: <span className="font-mono text-foreground">cantidad</span>
            </p>
            <div className="mt-3 overflow-x-auto rounded-md border bg-background">
              <table className="w-full min-w-[280px] text-xs">
                <thead>
                  <tr className="border-b bg-muted/50">
                    <th className="px-3 py-2 text-left font-semibold">codigo_barra</th>
                    <th className="px-3 py-2 text-left font-semibold">cantidad</th>
                  </tr>
                </thead>
                <tbody className="font-mono">
                  <tr className="border-b">
                    <td className="px-3 py-2">7802100505323</td>
                    <td className="px-3 py-2">1</td>
                  </tr>
                  <tr>
                    <td className="px-3 py-2">7802100001719</td>
                    <td className="px-3 py-2">1</td>
                  </tr>
                </tbody>
              </table>
            </div>
            <ul className="text-muted-foreground mt-3 list-inside list-disc space-y-1 text-xs">
              <li>El código puede venir como texto o número.</li>
              <li>
                También se aceptan columnas: barcode, codigo, código, cod_barra, código_barra.
              </li>
              <li>
                Recomendado: formato <strong className="text-foreground">texto</strong> para evitar
                pérdida de ceros iniciales.
              </li>
              <li>Si no se informa cantidad, se genera 1 etiqueta por código.</li>
            </ul>
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <div className="flex items-center justify-between">
            <CardTitle>Cola de etiquetas</CardTitle>
            {rows.length > 0 && (
              <Button
                variant="outline"
                size="sm"
                  onClick={() => {
                    setRows([])
                    setPrintWarning(null)
                  }}
                className="text-destructive hover:text-destructive"
              >
                Limpiar lista
              </Button>
            )}
          </div>
        </CardHeader>
        <CardContent>
          {rows.length === 0 ? (
            <div className="flex flex-col items-center justify-center py-12 text-muted-foreground">
              <Tag className="mb-4 h-12 w-12" />
              <p>Sin etiquetas en cola</p>
              <p className="text-sm">Escanee un código o importe un Excel</p>
            </div>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b text-left text-muted-foreground">
                    <th className="pb-3 pr-2">Código</th>
                    <th className="pb-3 pr-2">Producto</th>
                    <th className="pb-3 pr-2">Tipo</th>
                    <th className="pb-3 pr-2 text-right">Precio</th>
                    {editableOffers && (
                      <th className="pb-3 pr-2 text-right">Precio ref.</th>
                    )}
                    <th className="pb-3 pr-2 text-center">Cant.</th>
                    {editableOffers && (
                      <th className="pb-3 pr-2 text-center">Oferta</th>
                    )}
                    <th className="pb-3" />
                  </tr>
                </thead>
                <tbody>
                  {rows.map((row) => (
                    <tr key={row.id} className="border-b last:border-0 hover:bg-muted/40">
                      <td className="py-3 pr-2 font-mono text-xs">{row.barcode}</td>
                      <td className="py-3 pr-2 font-medium">{row.displayName}</td>
                      <td className="py-3 pr-2 text-muted-foreground">{row.productType || "—"}</td>
                      <td className="py-3 pr-2 text-right font-semibold">
                        {formatCurrency(labelFormat === "C" && row.isOffer ? row.salePrice ?? row.price : row.price)}
                      </td>
                      {editableOffers && (
                        <td className="py-3 pr-2">
                          <Input
                            type="number"
                            min={1}
                            className="h-8 w-24 text-right text-xs"
                            placeholder="Antes"
                            value={row.regularPrice ?? ""}
                            onChange={(e) => {
                              const v = e.target.value
                              setRows((prev) =>
                                prev.map((r) =>
                                  r.id === row.id
                                    ? {
                                        ...r,
                                        regularPrice: v === "" ? null : Number(v),
                                        isOffer: v !== "" || r.isOffer,
                                      }
                                    : r,
                                ),
                              )
                            }}
                          />
                        </td>
                      )}
                      <td className="py-3 pr-2">
                        <div className="flex items-center justify-center gap-1">
                          <Button
                            variant="outline"
                            size="icon"
                            className="h-7 w-7"
                            onClick={() =>
                              setRows((prev) =>
                                prev.map((r) =>
                                  r.id === row.id
                                    ? { ...r, quantity: Math.max(1, r.quantity - 1) }
                                    : r,
                                ),
                              )
                            }
                          >
                            −
                          </Button>
                          <span className="w-8 text-center">{row.quantity}</span>
                          <Button
                            variant="outline"
                            size="icon"
                            className="h-7 w-7"
                            onClick={() =>
                              setRows((prev) =>
                                prev.map((r) =>
                                  r.id === row.id ? { ...r, quantity: r.quantity + 1 } : r,
                                ),
                              )
                            }
                          >
                            +
                          </Button>
                        </div>
                      </td>
                      {editableOffers && (
                        <td className="py-3 pr-2 text-center">
                          <Switch
                            checked={row.isOffer}
                            onCheckedChange={(checked) =>
                              setRows((prev) =>
                                prev.map((r) =>
                                  r.id === row.id
                                    ? {
                                        ...r,
                                        isOffer: checked,
                                      }
                                    : r,
                                ),
                              )
                            }
                          />
                        </td>
                      )}
                      <td className="py-3">
                        <Button
                          variant="ghost"
                          size="icon"
                          className="h-8 w-8 text-muted-foreground hover:text-destructive"
                          onClick={() => setRows((prev) => prev.filter((r) => r.id !== row.id))}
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

      <Dialog
        open={excelReviewOpen}
        onOpenChange={(open) => {
          setExcelReviewOpen(open)
          if (!open) setExcelReview(null)
        }}
      >
        <DialogContent className="max-h-[85vh] max-w-2xl overflow-y-auto">
          <DialogHeader>
            <DialogTitle>Resultado de importación Excel</DialogTitle>
            <DialogDescription>
              {excelReview?.fileName ?? "Archivo cargado"}
            </DialogDescription>
          </DialogHeader>
          {excelReview ? (
            <div className="space-y-4 text-sm">
              <div className="grid grid-cols-2 gap-3">
                <div className="rounded-md border bg-muted/30 px-3 py-2">
                  <p className="text-muted-foreground text-xs">Códigos leídos</p>
                  <p className="text-lg font-semibold">{excelReview.totalRead}</p>
                </div>
                <div className="rounded-md border bg-emerald-50 px-3 py-2">
                  <p className="text-xs text-emerald-800">Encontrados</p>
                  <p className="text-lg font-semibold text-emerald-900">
                    {excelReview.resolved.length}
                  </p>
                </div>
              </div>

              {excelReview.barcodeMappings.length > 0 ? (
                <div className="rounded-md border border-sky-200 bg-sky-50 px-3 py-2">
                  <p className="font-medium text-sky-900">
                    Códigos corregidos ({excelReview.barcodeMappings.length})
                  </p>
                  <ul className="mt-2 max-h-36 space-y-1.5 overflow-y-auto text-xs text-sky-950">
                    {excelReview.barcodeMappings.map((m) => (
                      <li key={`${m.read}-${m.matched}`} className="font-mono">
                        Leído: {m.read} → encontrado como {m.matched}
                      </li>
                    ))}
                  </ul>
                </div>
              ) : null}

              {excelReview.duplicates.length > 0 ? (
                <div className="rounded-md border border-amber-200 bg-amber-50 px-3 py-2">
                  <p className="font-medium text-amber-900">
                    Duplicados en el archivo ({excelReview.duplicates.length})
                  </p>
                  <ul className="mt-2 max-h-28 space-y-1 overflow-y-auto font-mono text-xs text-amber-950">
                    {excelReview.duplicates.map((d) => (
                      <li key={d.barcode}>
                        {d.barcode} · {d.count} veces
                      </li>
                    ))}
                  </ul>
                  <p className="text-muted-foreground mt-2 text-xs">
                    Las cantidades de códigos repetidos se sumarán al agregar.
                  </p>
                </div>
              ) : null}

              {excelReview.notFound.length > 0 ? (
                <div className="rounded-md border border-destructive/30 bg-destructive/5 px-3 py-2">
                  <p className="font-medium text-destructive">
                    No encontrados ({excelReview.notFound.length})
                  </p>
                  <div className="mt-2 max-h-48 overflow-y-auto rounded border bg-background">
                    <table className="w-full text-xs">
                      <thead>
                        <tr className="border-b bg-muted/40 text-left">
                          <th className="px-2 py-1.5 font-medium">Código leído</th>
                          <th className="px-2 py-1.5 font-medium">Variantes probadas</th>
                          <th className="px-2 py-1.5 font-medium">Motivo</th>
                        </tr>
                      </thead>
                      <tbody>
                        {excelReview.notFound.map((nf) => (
                          <tr key={nf.readBarcode} className="border-b align-top">
                            <td className="px-2 py-1.5 font-mono">
                              {nf.readBarcode}
                              {nf.quantity > 1 ? (
                                <span className="text-muted-foreground block font-sans">
                                  cant. {nf.quantity}
                                </span>
                              ) : null}
                            </td>
                            <td className="px-2 py-1.5 font-mono text-[11px] leading-relaxed text-muted-foreground">
                              {nf.triedBarcodes.join(" · ")}
                            </td>
                            <td className="px-2 py-1.5">{nf.error}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              ) : null}

              {excelReview.resolved.length === 0 ? (
                <p className="text-muted-foreground text-sm">
                  Ningún código del archivo existe en la lista de precios seleccionada.
                </p>
              ) : (
                <p className="text-muted-foreground text-sm">
                  Se agregarán solo los {excelReview.resolved.length} producto(s) encontrados.
                </p>
              )}
            </div>
          ) : null}
          <DialogFooter className="gap-2 sm:gap-0">
            <Button
              type="button"
              variant="outline"
              onClick={() => {
                setExcelReviewOpen(false)
                setExcelReview(null)
              }}
            >
              Cancelar
            </Button>
            <Button
              type="button"
              onClick={confirmExcelImport}
              disabled={!excelReview || excelReview.resolved.length === 0}
            >
              Agregar {excelReview?.resolved.length ?? 0} encontrados
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={previewOpen} onOpenChange={setPreviewOpen}>
        <DialogContent className="max-h-[85vh] max-w-5xl overflow-y-auto">
          <DialogHeader>
            <DialogTitle>Vista previa — {LABEL_FORMATS[labelFormat].shortLabel}</DialogTitle>
            <DialogDescription>
              {gridPreview.cols}×{gridPreview.rows} = {gridPreview.perPage} etiquetas por hoja carta
            </DialogDescription>
          </DialogHeader>
          <div className="rounded-lg border bg-white p-4">
            <div
              className="grid gap-1.5"
              style={{
                gridTemplateColumns: `repeat(${gridPreview.cols}, minmax(0, 1fr))`,
              }}
            >
              {printItems
                .flatMap((item) =>
                  Array.from({ length: item.quantity }, (_, i) => ({
                    ...item,
                    key: `${item.barcode}-${i}`,
                  })),
                )
                .slice(0, gridPreview.perPage)
                .map((item) => (
                  <div
                    key={item.key}
                    className={`flex min-h-[88px] flex-col rounded border border-slate-200 bg-white p-1.5 text-left ${
                      labelFormat === "C" ? "min-h-[120px]" : ""
                    } ${labelFormat === "A" ? "min-h-[64px]" : ""}`}
                  >
                    {/* eslint-disable-next-line @next/next/no-img-element */}
                    <img
                      src={QUILLOTANA_LOGO_GRUPO_URL}
                      alt="Quillotana"
                      className={`mb-0.5 object-contain object-left ${
                        labelFormat === "C"
                          ? "h-5"
                          : labelFormat === "B"
                            ? "h-4"
                            : "h-3"
                      }`}
                    />
                    {labelFormat === "C" && (
                      <span className="mb-0.5 rounded bg-red-600 px-1 py-0.5 text-center text-[8px] font-bold text-white">
                        OFERTA
                      </span>
                    )}
                    {showProductType && item.productType && labelFormat !== "A" && (
                      <span className="text-[7px] font-semibold uppercase text-slate-600">
                        {item.productType}
                      </span>
                    )}
                    <p
                      className={`font-bold leading-tight text-slate-900 ${
                        labelFormat === "C"
                          ? "line-clamp-2 text-[9px]"
                          : labelFormat === "B"
                            ? "line-clamp-2 text-[8px]"
                            : "line-clamp-2 text-[7px]"
                      }`}
                    >
                      {labelFormat === "A"
                        ? [item.productName, item.variantName]
                            .filter(
                              (v, i, arr) =>
                                v &&
                                (i === 0 ||
                                  v.trim().toLowerCase() !== arr[0]?.trim().toLowerCase()),
                            )
                            .join(" ")
                        : item.productName}
                    </p>
                    {labelFormat !== "A" &&
                      item.variantName &&
                      item.variantName !== item.productName && (
                        <p className="line-clamp-1 text-[7px] text-slate-600">{item.variantName}</p>
                      )}
                    {showPrice && (
                      <div className="mt-auto pt-0.5 text-center">
                        {labelFormat === "C" &&
                        item.regular_price != null &&
                        item.sale_price != null ? (
                          <>
                            <p className="text-[7px] text-slate-400 line-through">
                              ANTES {formatCurrency(item.regular_price)}
                            </p>
                            <p className="text-[11px] font-bold text-red-600">
                              AHORA {formatCurrency(item.sale_price)}
                            </p>
                          </>
                        ) : (
                          <p
                            className={`font-bold ${
                              labelFormat === "C"
                                ? "text-[11px] text-red-600"
                                : labelFormat === "B"
                                  ? "text-[10px]"
                                  : "text-[8px]"
                            }`}
                          >
                            {formatCurrency(
                              labelFormat === "C" ? item.sale_price ?? item.price : item.price,
                            )}
                          </p>
                        )}
                      </div>
                    )}
                    {showBarcode && (
                      <div className="mt-0.5 border-t border-dashed border-slate-200 pt-0.5 text-center">
                        <div className="mx-auto mb-0.5 h-3 max-w-full bg-[repeating-linear-gradient(90deg,#000_0_2px,#fff_2px_3px)]" />
                        <p className="font-mono text-[6px] text-slate-700">{item.barcode}</p>
                      </div>
                    )}
                  </div>
                ))}
            </div>
          </div>
          <div className="flex justify-end gap-2">
            <Button variant="outline" onClick={() => setPreviewOpen(false)}>
              Cerrar
            </Button>
            <Button onClick={() => void handleExportPdf()} disabled={!canPrint}>
              <Printer className="mr-2 h-4 w-4" />
              {pdfLoading ? "Validando precios…" : "Exportar PDF"}
            </Button>
          </div>
        </DialogContent>
      </Dialog>
    </div>
  )
}
