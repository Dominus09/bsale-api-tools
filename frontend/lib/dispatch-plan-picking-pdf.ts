import { formatClp } from "@/lib/ors-map-ui"
import {
  categoryStatsFromItems,
  clientDeliveryNotes,
  clientPhone,
  commercialBoxesValue,
  countDistinctClients,
  displayCityLabel,
  formatCommercialBoxesCell,
  formatOperativeBoxes,
  formatPickingQuantity,
  normalizePickingCategory,
  parseCommuneSector,
  productLineLabel,
  stablePickingKpiLine,
  visibleStopNumber,
} from "@/lib/picking-display"
import {
  createPdfLogoDocState,
  drawQuillotanaLogoOnPdf,
  loadQuillotanaLogoForPdf,
  PDF_LOGO_WIDTH_MM,
  type PdfLogoDocState,
  type PdfLogoPayload,
} from "@/lib/quillotana-logo-pdf"
import type {
  DispatchPlanPickingClientRow,
  DispatchPlanPickingHeader,
  DispatchPlanPickingProductRow,
} from "@/lib/api"

const MARGIN = { left: 6, right: 6, top: 6, bottom: 11 }
const HEADER_TEXT_TOP = 13
const HEADER_TEXT_BOTTOM = 29

function slugFile(s: string): string {
  return s.replace(/[^\w\-]+/g, "_").slice(0, 40) || "plan"
}

type PdfMeta = {
  version?: number | null
  generatedAt?: string | null
  planningNumber?: string | null
}

type LayoutMode = "comfortable" | "normal" | "compact"

type PdfCol = {
  key: string
  w: number
  align?: "left" | "right" | "center"
}

function layoutForRowCount(n: number): LayoutMode {
  // Operación típica ~30; excepcional 35–40. Priorizar legibilidad.
  if (n <= 30) return "comfortable"
  if (n <= 40) return "normal"
  return "compact"
}

function planLabel(header: DispatchPlanPickingHeader): string {
  const pn = (header.planning_number || "").trim()
  if (!pn) return "Planificación"
  return pn.toUpperCase().startsWith("PLAN") ? pn : `PLAN-${pn}`
}

function pickingTitle(base: string, header: DispatchPlanPickingHeader): string {
  const batch = (header as DispatchPlanPickingHeader & { load_batch?: { name?: string } })
    .load_batch?.name
  return batch ? `${base} — ${batch}` : base
}

function crewLabel(header: DispatchPlanPickingHeader): string {
  return header.driver_name || header.driver_label || "—"
}

function assistantLabel(header: DispatchPlanPickingHeader): string {
  if (header.assistant_names?.length) return header.assistant_names.join(", ")
  return header.assistant_label || "—"
}

function sellerLine(client: DispatchPlanPickingClientRow): string {
  const name = (client.seller_name || "").trim() || "—"
  const phone = (client.seller_phone || "").trim()
  return phone ? `${name} · ${phone}` : name
}

function sealLabel(header: DispatchPlanPickingHeader): string {
  const s = (header.sello || "").trim()
  return s || "—"
}

function contentWidth(pageW: number): number {
  return pageW - MARGIN.left - MARGIN.right
}

function applyFooters(doc: import("jspdf").jsPDF, meta: PdfMeta) {
  const total = doc.getNumberOfPages()
  const w = doc.internal.pageSize.getWidth()
  const h = doc.internal.pageSize.getHeight()
  const plan = meta.planningNumber ? `Planificación ${meta.planningNumber}` : "Planificación"
  const ver = meta.version != null ? `Snapshot v${meta.version}` : "Snapshot"
  for (let p = 1; p <= total; p++) {
    doc.setPage(p)
    doc.setDrawColor(200, 200, 200)
    doc.setLineWidth(0.2)
    doc.line(MARGIN.left, h - MARGIN.bottom - 2, w - MARGIN.right, h - MARGIN.bottom - 2)
    doc.setFontSize(6.5)
    doc.setTextColor(70, 70, 70)
    doc.setFont("helvetica", "bold")
    doc.text("Grupo Quillotana ERP", MARGIN.left, h - MARGIN.bottom + 1)
    doc.setFont("helvetica", "normal")
    doc.text(plan, MARGIN.left, h - MARGIN.bottom + 4.5)
    doc.text(ver, w / 2, h - MARGIN.bottom + 1, { align: "center" })
    doc.text(`Página ${p} de ${total}`, w - MARGIN.right, h - MARGIN.bottom + 2.5, {
      align: "right",
    })
    doc.setTextColor(0, 0, 0)
  }
}

function tableXBounds(cols: PdfCol[], x0: number): number[] {
  const xs = [x0]
  for (const c of cols) xs.push(xs[xs.length - 1] + c.w)
  return xs
}

function drawTableHeader(
  doc: import("jspdf").jsPDF,
  cols: PdfCol[],
  x0: number,
  y: number,
  fontSize: number,
  rowH: number,
): number {
  const xs = tableXBounds(cols, x0)
  const w = xs[xs.length - 1] - x0
  doc.setFillColor(30, 64, 120)
  doc.rect(x0, y - rowH + 1.2, w, rowH, "F")
  doc.setTextColor(255, 255, 255)
  doc.setFont("helvetica", "bold")
  doc.setFontSize(fontSize)
  for (let i = 0; i < cols.length; i++) {
    const align = cols[i].align ?? "left"
    const tx = align === "right" ? xs[i + 1] - 1.5 : xs[i] + 1.5
    doc.text(cols[i].key, tx, y, { align: align === "right" ? "right" : "left" })
  }
  doc.setTextColor(0, 0, 0)
  doc.setFont("helvetica", "normal")
  return y + 1.2
}

function drawRowGrid(
  doc: import("jspdf").jsPDF,
  cols: PdfCol[],
  x0: number,
  yTop: number,
  rowH: number,
  shade = false,
) {
  const xs = tableXBounds(cols, x0)
  const w = xs[xs.length - 1] - x0
  if (shade) {
    doc.setFillColor(248, 250, 252)
    doc.rect(x0, yTop, w, rowH, "F")
  }
  doc.setDrawColor(210, 214, 220)
  doc.setLineWidth(0.15)
  doc.rect(x0, yTop, w, rowH, "S")
  for (let i = 1; i < xs.length - 1; i++) {
    doc.line(xs[i], yTop, xs[i], yTop + rowH)
  }
}

function drawCellText(
  doc: import("jspdf").jsPDF,
  text: string,
  col: PdfCol,
  x: number,
  y: number,
  fontSize: number,
  lineH: number,
): number {
  const pad = 1.2
  const maxW = col.w - pad * 2
  const lines = doc.splitTextToSize(text || "", maxW) as string[]
  const align = col.align ?? "left"
  for (let i = 0; i < lines.length; i++) {
    const ty = y + pad + (i + 1) * lineH - 0.5
    const tx =
      align === "right" ? x + col.w - pad : align === "center" ? x + col.w / 2 : x + pad
    // Celda vacía ("") permanece en blanco — p.ej. columna Control para escritura manual.
    const piece = lines[i] ?? ""
    if (piece === "" && text === "") continue
    doc.text(piece || "—", tx, ty, {
      align: align === "right" ? "right" : align === "center" ? "center" : "left",
    })
  }
  return Math.max(lineH * lines.length + pad * 2, lineH + pad)
}

function drawBrandedHeader(
  doc: import("jspdf").jsPDF,
  y: number,
  header: DispatchPlanPickingHeader,
  title: string,
  kpiLine: string,
  logo: PdfLogoPayload | null,
  logoState: PdfLogoDocState,
  opts?: { compact?: boolean },
): number {
  const pageW = doc.internal.pageSize.getWidth()
  const compact = Boolean(opts?.compact)
  const textTop = compact ? 10 : HEADER_TEXT_TOP
  const textBottom = compact ? 24 : HEADER_TEXT_BOTTOM
  const textX = MARGIN.left + (logo ? PDF_LOGO_WIDTH_MM + 3 : 0)
  const textBlockCenter = (textTop + textBottom) / 2

  if (logo) {
    const logoH = PDF_LOGO_WIDTH_MM / logo.aspectRatio
    const logoY = textBlockCenter - logoH / 2
    drawQuillotanaLogoOnPdf(doc, logo, logoState, MARGIN.left, logoY, PDF_LOGO_WIDTH_MM)
  } else {
    doc.setFont("helvetica", "bold")
    doc.setFontSize(compact ? 9 : 10)
    doc.setTextColor(30, 64, 120)
    doc.text("GRUPO QUILLOTANA", textX, textTop)
  }

  doc.setFont("helvetica", "bold")
  doc.setFontSize(compact ? 11 : 12)
  doc.setTextColor(30, 64, 120)
  doc.text(title, textX, textTop + 3.5)
  doc.setTextColor(0, 0, 0)
  doc.setFont("helvetica", "normal")
  doc.setFontSize(compact ? 7 : 7.5)
  doc.text(
    `${header.planning_number} · ${header.delivery_date} · ${header.truck_name}`,
    textX,
    textTop + 8,
  )
  doc.text(
    `Chofer: ${crewLabel(header)} · Peonetas: ${assistantLabel(header)} · Sello: ${sealLabel(header)}`,
    textX,
    textTop + 11.5,
  )
  doc.text(
    `${header.route_name || ""}${header.communes ? ` · ${header.communes}` : ""}`,
    textX,
    textTop + 15,
  )

  const ruleY = textBottom + 1.5
  doc.setDrawColor(30, 64, 120)
  doc.setLineWidth(0.3)
  doc.line(MARGIN.left, ruleY, pageW - MARGIN.right, ruleY)

  y = Math.max(y, ruleY + 2)
  const kpiH = compact ? 5.5 : 7.5
  doc.setFillColor(241, 245, 249)
  doc.rect(MARGIN.left, y, contentWidth(pageW), kpiH, "F")
  doc.setFont("helvetica", "bold")
  doc.setFontSize(compact ? 6.5 : 7)
  if (compact) {
    doc.text(`Resumen · ${kpiLine}`, MARGIN.left + 2, y + 3.6, {
      maxWidth: contentWidth(pageW) - 4,
    })
  } else {
    doc.text("Resumen de carga", MARGIN.left + 2, y + 3)
    doc.setFont("helvetica", "normal")
    doc.text(kpiLine, MARGIN.left + 2, y + 6.2, { maxWidth: contentWidth(pageW) - 4 })
  }
  doc.setFont("helvetica", "normal")
  return y + kpiH + (compact ? 1.5 : 2)
}

function drawPickingWarnings(doc: import("jspdf").jsPDF, y: number, warnings?: string[]): number {
  if (!warnings?.length) return y
  const width = contentWidth(doc.internal.pageSize.getWidth())
  const visible = warnings.slice(0, 3).map((message) => `Aviso: ${message}`)
  const remaining = warnings.length - visible.length
  if (remaining > 0) {
    visible.push(`Revisar ${remaining} ${remaining === 1 ? "aviso adicional" : "avisos adicionales"} en el ERP.`)
  }
  doc.setTextColor(180, 83, 9)
  doc.setFontSize(6.5)
  y += 1.5
  for (const message of visible) {
    const lines: string[] = doc.splitTextToSize(message, width)
    doc.text(lines, MARGIN.left, y)
    y += lines.length * 3.5
  }
  doc.setTextColor(0, 0, 0)
  return y
}

/** Escala columnas para ocupar el ancho útil de la página. */
function fitColumns(cols: PdfCol[], targetWidth: number): PdfCol[] {
  const sum = cols.reduce((s, c) => s + c.w, 0)
  if (sum <= 0) return cols
  const scale = targetWidth / sum
  return cols.map((c) => ({ ...c, w: Math.round(c.w * scale * 10) / 10 }))
}

/** Construye PDF picking cliente (tabla compacta operativa). Exportable para muestras. */
export async function buildDispatchPlanPickingClientePdf(params: {
  header: DispatchPlanPickingHeader
  clients: DispatchPlanPickingClientRow[]
  warnings?: string[]
  version?: number | null
  generatedAt?: string | null
}): Promise<import("jspdf").jsPDF> {
  const { jsPDF } = await import("jspdf")
  const doc = new jsPDF({ orientation: "landscape", unit: "mm", format: "letter" })
  const pageW = doc.internal.pageSize.getWidth()
  const pageH = doc.internal.pageSize.getHeight()
  const logo = await loadQuillotanaLogoForPdf()
  const logoState = createPdfLogoDocState()
  const meta: PdfMeta = {
    version: params.version,
    generatedAt: params.generatedAt,
    planningNumber: planLabel(params.header),
  }
  const mode = layoutForRowCount(params.clients.length)
  const fontSize = mode === "comfortable" ? 6.5 : mode === "compact" ? 5.1 : 5.8
  const lineH = fontSize * 0.4
  const bottomY = pageH - MARGIN.bottom - 5
  const x0 = MARGIN.left

  // Tabla compacta alineada al formato operativo (Excel chofer / PDF impreso).
  const cols = fitColumns(
    [
      { key: "Orden", w: 7 },
      { key: "Ciudad / sector", w: 16 },
      { key: "Cliente", w: 22 },
      { key: "Fantasía", w: 16 },
      { key: "Teléfono", w: 14 },
      { key: "Dirección", w: 36 },
      { key: "Documento", w: 12 },
      { key: "Pago", w: 12 },
      { key: "Obs", w: 22 },
      { key: "Vendedor", w: 16 },
      { key: "Total", w: 15, align: "right" },
    ],
    contentWidth(pageW),
  )

  const kpiLine = stablePickingKpiLine(params.header, params.clients, [], formatClp)

  let y = drawBrandedHeader(
    doc,
    MARGIN.top,
    params.header,
    pickingTitle("Picking Cliente", params.header),
    kpiLine,
    logo,
    logoState,
  )

  y = drawPickingWarnings(doc, y, params.warnings)

  const headH = mode === "compact" ? 4.2 : 5
  const drawHead = () => {
    doc.setFontSize(fontSize)
    y = drawTableHeader(doc, cols, x0, y + headH, fontSize, headH)
  }

  drawHead()

  let total = 0
  let rowIdx = 0
  const minRouteOrder = params.clients.reduce((min, c) => {
    const ro = Number(c.route_order)
    return Number.isFinite(ro) ? Math.min(min, ro) : min
  }, 0)

  for (const c of params.clients) {
    const geo = parseCommuneSector(c.city)
    const cityLabel =
      geo.displaySector
        ? `${geo.displayCommune} · ${geo.displaySector}`
        : geo.displayCommune || displayCityLabel(c.city)
    const notes = clientDeliveryNotes(c)
    const tel = clientPhone(c)
    const amt = Number(c.document_total) || 0
    total += amt
    const stopNo = visibleStopNumber(c.route_order, minRouteOrder)
    const cellTexts = [
      String(stopNo),
      cityLabel,
      c.client_name || "",
      c.fantasy_name || "",
      tel,
      c.address || "",
      String(c.document_number ?? ""),
      c.payment_method || "",
      notes,
      sellerLine(c),
      formatClp(amt),
    ]

    let maxRowH = lineH + 2.2
    for (let i = 0; i < cols.length; i++) {
      const lines = doc.splitTextToSize(cellTexts[i], cols[i].w - 2.5) as string[]
      maxRowH = Math.max(maxRowH, lineH * lines.length + 2.2)
    }

    if (y + maxRowH > bottomY) {
      doc.addPage()
      y = drawBrandedHeader(
        doc,
        MARGIN.top,
        params.header,
        "Picking Cliente (cont.)",
        kpiLine,
        logo,
        logoState,
      )
      drawHead()
    }

    drawRowGrid(doc, cols, x0, y, maxRowH, rowIdx % 2 === 1)
    doc.setFontSize(fontSize)
    let x = x0
    for (let i = 0; i < cols.length; i++) {
      drawCellText(doc, cellTexts[i], cols[i], x, y, fontSize, lineH)
      x += cols[i].w
    }
    y += maxRowH
    rowIdx += 1
  }

  doc.setFont("helvetica", "bold")
  doc.setFontSize(7.5)
  doc.text(
    `Total general: ${formatClp(total)} · ${countDistinctClients(params.clients)} clientes · ${params.clients.length} documentos`,
    MARGIN.left,
    Math.min(y + 4, bottomY),
  )

  applyFooters(doc, meta)
  return doc
}

export async function exportDispatchPlanPickingClientePdf(params: {
  header: DispatchPlanPickingHeader
  clients: DispatchPlanPickingClientRow[]
  warnings?: string[]
  version?: number | null
  generatedAt?: string | null
}): Promise<void> {
  const doc = await buildDispatchPlanPickingClientePdf(params)
  const slug = slugFile(params.header.truck_name)
  doc.save(`picking_cliente_${slug}_${params.header.delivery_date?.slice(0, 10) || "plan"}.pdf`)
}

type PickingProductoPdfParams = {
  header: DispatchPlanPickingHeader
  items: DispatchPlanPickingProductRow[]
  warnings?: string[]
  version?: number | null
  generatedAt?: string | null
}

/** Construye PDF picking producto (tabla bodega operativa, A4 horizontal en cargas grandes). */
export async function buildDispatchPlanPickingProductoPdf(
  params: PickingProductoPdfParams,
): Promise<import("jspdf").jsPDF> {
  const { jsPDF } = await import("jspdf")
  const largeLoad = params.items.length >= 25
  const doc = new jsPDF({
    orientation: largeLoad ? "landscape" : "portrait",
    unit: "mm",
    format: "a4",
  })
  const pageW = doc.internal.pageSize.getWidth()
  const pageH = doc.internal.pageSize.getHeight()
  const logo = await loadQuillotanaLogoForPdf()
  const logoState = createPdfLogoDocState()
  const meta: PdfMeta = {
    version: params.version,
    generatedAt: params.generatedAt,
    planningNumber: planLabel(params.header),
  }
  // Legibilidad primero: no bajar de ~6.5 pt; densidad vía landscape + filas compactas.
  const fontSize = largeLoad ? 6.6 : params.items.length <= 30 ? 7.2 : 6.8
  const lineH = fontSize * 0.4
  const bottomY = pageH - MARGIN.bottom - 5
  const x0 = MARGIN.left
  const catH = 4.2
  const controlMinH = 5.2
  const minRowsAfterCat = 2
  const maxProductLines = 2

  // Unidades + Cajas (número) + Control vacío para anotación manual.
  const cols = fitColumns(
    [
      { key: "Sucursal", w: largeLoad ? 28 : 22 },
      { key: "Producto", w: largeLoad ? 78 : 52 },
      { key: "Código", w: largeLoad ? 36 : 28 },
      { key: "Unidades", w: 16, align: "center" },
      { key: "Cajas", w: 14, align: "center" },
      { key: "CONTROL", w: largeLoad ? 24 : 20, align: "center" },
      { key: "Monto", w: 20, align: "right" },
    ],
    contentWidth(pageW),
  )

  const kpiLine = stablePickingKpiLine(params.header, [], params.items, formatClp)
  const headerOpts = { compact: true }

  const startPageBody = (continued: boolean, categoryCont?: string) => {
    y = drawBrandedHeader(
      doc,
      MARGIN.top,
      params.header,
      continued
        ? pickingTitle("Picking Producto (cont.)", params.header)
        : pickingTitle("Picking Producto", params.header),
      kpiLine,
      logo,
      logoState,
      headerOpts,
    )
    if (!continued) y = drawPickingWarnings(doc, y, params.warnings)
    doc.setFontSize(fontSize)
    y = drawTableHeader(doc, cols, x0, y + 4.8, fontSize, 4.8)
    if (categoryCont) {
      doc.setFillColor(226, 232, 240)
      doc.rect(x0, y, contentWidth(pageW), catH, "F")
      doc.setFont("helvetica", "bold")
      doc.setFontSize(fontSize)
      doc.text(`${categoryCont} (cont.)`, x0 + 1.5, y + 2.9)
      doc.setFont("helvetica", "normal")
      y += catH
    }
  }

  let y = 0
  startPageBody(false)

  let currentType = ""
  let lastSucursal = ""
  let totalUnits = 0
  let totalBoxes = 0
  let totalMonto = 0
  let rowIdx = 0

  const ensureSpace = (need: number, categoryCont?: string) => {
    if (y + need <= bottomY) return
    doc.addPage()
    startPageBody(true, categoryCont)
  }

  for (const item of params.items) {
    const tipo = normalizePickingCategory(item.tipo_producto)
    if (tipo !== currentType) {
      // Evitar encabezado de categoría huérfano al pie de página.
      ensureSpace(catH + controlMinH * minRowsAfterCat)
      currentType = tipo
      lastSucursal = ""
      const stats = categoryStatsFromItems(params.items, tipo)
      doc.setFillColor(226, 232, 240)
      doc.rect(x0, y, contentWidth(pageW), catH, "F")
      doc.setDrawColor(180, 190, 200)
      doc.setLineWidth(0.15)
      doc.rect(x0, y, contentWidth(pageW), catH, "S")
      doc.setFont("helvetica", "bold")
      doc.setFontSize(fontSize)
      doc.text(
        `${tipo.toUpperCase()}  ·  ${stats.skus} SKU · ${formatPickingQuantity(stats.units)} u · ${formatOperativeBoxes(stats.boxes)} cj · ${formatClp(stats.monto)}`,
        x0 + 1.5,
        y + 2.9,
        { maxWidth: contentWidth(pageW) - 3 },
      )
      doc.setFont("helvetica", "normal")
      y += catH
    }

    const u = Number(item.unidades) || 0
    const boxes = commercialBoxesValue(item)
    const m = Number(item.total_monto) || 0
    totalUnits += u
    if (boxes != null) totalBoxes += boxes
    totalMonto += m

    const sucursal = (item.sucursal_bodega || "BODEGA CENTRAL").trim()
    const showSucursal = sucursal !== lastSucursal
    if (showSucursal) lastSucursal = sucursal

    const productRaw = productLineLabel(item)
    const productWrapped = doc.splitTextToSize(productRaw, cols[1].w - 2.2) as string[]
    const productCell =
      productWrapped.length <= maxProductLines
        ? productRaw
        : `${productWrapped.slice(0, maxProductLines - 1).join(" ")} ${String(productWrapped[maxProductLines - 1] || "").replace(/…$/, "")}…`

    const cellTexts = [
      showSucursal ? sucursal : "",
      productCell,
      item.codigo_barras || "—",
      formatPickingQuantity(u),
      formatCommercialBoxesCell(item),
      "",
      formatClp(m),
    ]

    let maxRowH = Math.max(lineH + 2.0, controlMinH)
    for (let i = 0; i < cols.length; i++) {
      const lines = doc.splitTextToSize(cellTexts[i], cols[i].w - 2.2) as string[]
      const capped = i === 1 ? lines.slice(0, maxProductLines) : lines
      maxRowH = Math.max(maxRowH, lineH * Math.max(capped.length, 1) + 2.0)
    }

    ensureSpace(maxRowH, currentType)

    drawRowGrid(doc, cols, x0, y, maxRowH, rowIdx % 2 === 1)
    doc.setFontSize(fontSize)
    let x = x0
    for (let i = 0; i < cols.length; i++) {
      drawCellText(doc, cellTexts[i], cols[i], x, y, fontSize, lineH)
      x += cols[i].w
    }
    y += maxRowH
    rowIdx += 1
  }

  const totalsLine = `Totales: ${formatPickingQuantity(totalUnits)} unidades · ${formatOperativeBoxes(totalBoxes)} cajas · ${formatClp(totalMonto)}`
  if (y + 6 > bottomY) {
    // Evitar página casi vacía con cabecera de tabla: solo encabezado compacto + totales.
    doc.addPage()
    y = drawBrandedHeader(
      doc,
      MARGIN.top,
      params.header,
      pickingTitle("Picking Producto (cont.)", params.header),
      kpiLine,
      logo,
      logoState,
      headerOpts,
    )
  }
  doc.setFont("helvetica", "bold")
  doc.setFontSize(7.2)
  doc.text(totalsLine, MARGIN.left, y + 4)

  applyFooters(doc, meta)
  return doc
}

export async function exportDispatchPlanPickingProductoPdf(
  params: PickingProductoPdfParams,
): Promise<void> {
  const doc = await buildDispatchPlanPickingProductoPdf(params)
  const slug = slugFile(params.header.truck_name)
  doc.save(`picking_producto_${slug}_${params.header.delivery_date?.slice(0, 10) || "plan"}.pdf`)
}
