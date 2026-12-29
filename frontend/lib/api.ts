import { OrsUnavailableError } from "@/lib/ors-confirmation"
import { getApiBaseUrl } from "@/lib/api-base"
import { prepareLabelResolveItems } from "@/lib/etiquetas-excel"
import {
  DEFAULT_FETCH_TIMEOUT_MS,
  DISPATCH_PREP_FETCH_TIMEOUT_MS,
  fetchDistinguishingTimeout,
  fetchWithTimeout,
  ORDERS_PURCHASE_FETCH_TIMEOUT_MS,
  ORS_FETCH_TIMEOUT_MS,
} from "@/lib/fetch-timeout"

const API_URL = getApiBaseUrl()

/** Token ficticio que emitía el antiguo modo demo; nunca es una sesión válida. */
const LEGACY_DEMO_TOKEN = "demo-token-12345"

const NETWORK_ERROR_MESSAGE =
  "No se pudo conectar con el servidor. Verifique su conexión e intente nuevamente."

export interface LoginResponse {
  token: string
  email: string
  role: string
  /** id de bsale.users cuando el backend lo emite (etapa 1 auth). */
  id?: number
}

export interface AuthMeResponse {
  id: number | null
  email: string
  role: string | null
  /** Propietario ERP: solo backend vía AUTH_OWNER_USER_IDS. */
  is_owner?: boolean
  management_access: boolean
  admin_access: boolean
  apps?: string[]
  profiles?: string[]
  erp_capabilities?: string[]
  permissions: {
    commercial_validation: boolean
    diagnostics: boolean
    costs: boolean
    margins: boolean
    user_admin_view?: boolean
    user_admin?: boolean
    user_admin_assign_adm?: boolean
  }
}

export interface Company {
  company_id: number
  name: string
}

export interface MarginProduct {
  id: number
  product_name: string
  cost: number
  price: number
  margin: number
  status: "LOW_MARGIN" | "OK" | "HIGH_MARGIN" | "ULTRA_HIGH_MARGIN"
  suggested_price: number
}

export interface MarginSummary {
  total_products: number
  low_margin_count: number
  ok_count: number
  high_margin_count: number
  ultra_high_margin_count: number
  average_margin: number
}

export interface MarginAlert {
  id: number
  product_name: string
  current_margin: number
  expected_margin: number
  alert_type: string
}

export interface ProductWithoutCost {
  id: number
  product_name: string
  sku?: string
  category?: string
}

export interface Supplier {
  id: number
  name: string
  contact_name: string | null
  phone: string | null
  email: string | null
  notes: string | null
  payment_method: string | null
  visit_day: string | null
  is_active: boolean
  created_at?: string
  updated_at?: string
}

export interface CreateSupplierPayload {
  name: string
  contact_name?: string | null
  phone?: string | null
  email?: string | null
  notes?: string | null
  payment_method?: string | null
  visit_day?: string | null
}

export interface UpdateSupplierPayload {
  name?: string
  contact_name?: string | null
  phone?: string | null
  email?: string | null
  notes?: string | null
  payment_method?: string | null
  visit_day?: string | null
  is_active?: boolean
}

/** Fila de bsale.vw_purchase_analysis (GET /purchase-analysis) */
export interface PurchaseAnalysisRow {
  company_id: number
  office_id: number
  variant_id: number
  product_type_name: string | null
  product_name: string | null
  variant_name: string | null
  barcode: string | null
  ventas_7_dias: number
  ventas_30_dias: number
  promedio_diario: number
  stock_actual: number
  costo_bruto: number
  /** Cobertura objetivo de la sugerencia (14 días). */
  dias_cobertura: number
  /** demanda_14d ≈ (ventas_30/30)*14 desde la vista. */
  demanda_proyectada: number
  unidades_a_comprar: number
  /** CxC desde bsale.variants.units_per_box; la vista puede completar con SEC en description si columna NULL/0. */
  units_per_box: number | null
  /** Coalesce(units_per_box útil, 1) — base para cajas_sugeridas y reglas de estado. */
  units_per_box_eff: number
  cajas_sugeridas: number
  /** estado_sistema (backend / vista). No usar como etiqueta en UI; el front calcula estado_usuario. */
  status: string
  costo_total_compra: number
}

export interface PurchaseOrderHeader {
  oc_id: number
  company_id: number
  company_name?: string | null
  office_id: number
  /** Nombre desde bsale.offices (sync Bsale); null si no hay fila */
  office_name?: string | null
  /** Bsale offices.state; activa en compras = 0 */
  office_state?: number | null
  supplier_id: number
  supplier_name: string | null
  fecha_emision: string | null
  fecha_entrega: string | null
  total_oc: number
  forma_pago: string | null
  responsable: string | null
  observacion: string | null
  status: string
  created_at?: string | null
}

export type PurchaseDataFreshnessStockStatus = "OK" | "REVISAR" | "DESACTUALIZADO"

export type PurchaseDataFreshnessSalesStatus = "OK" | "ESPERANDO ACTUALIZACIÓN" | "ERROR / NO ACTUALIZADO"

export interface PurchaseDataFreshness {
  company_id: number
  last_stock_update: string | null
  last_sales_update: string | null
  stock: {
    status: PurchaseDataFreshnessStockStatus
    minutes_ago: number | null
    message: string
  }
  sales: {
    status: PurchaseDataFreshnessSalesStatus
    message: string
  }
}

export interface PurchaseOfficeRef {
  office_id: number
  /** Nombre desde bsale.offices (sync Bsale); null si no hay fila */
  office_name: string | null
  /** Bsale offices.state; listado compras solo incluye state = 0 */
  office_state: number | null
  /** true en respuesta de purchase-offices (solo sucursales state = 0) */
  is_active: boolean | null
  /** Texto para mostrar en UI */
  label: string
}

export interface PurchaseLinePayload {
  variant_id?: number | null
  product_type_name?: string | null
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  cantidad: number
  units_per_box?: number | null
  costo_unitario: number
}

export interface GeneratePurchaseOrderFromLinesPayload {
  company_id: number
  office_id: number
  supplier_id: number
  fecha_entrega?: string | null
  forma_pago?: string | null
  responsable?: string | null
  observacion?: string | null
  lines: PurchaseLinePayload[]
}

export interface PurchaseOrderDetailRow {
  oc_detail_id: number
  oc_id: number
  company_id: number
  office_id: number
  variant_id: number | null
  product_type_name: string | null
  product_name: string | null
  variant_name: string | null
  barcode: string | null
  cantidad: number
  units_per_box: number | null
  cajas: number | null
  costo_unitario: number
  costo_total: number
  created_at?: string | null
}

export interface PurchaseManualItem {
  id: number
  company_id: number
  office_id: number
  supplier_id: number
  product_type_name: string | null
  product_name: string | null
  variant_name: string | null
  barcode: string | null
  units_per_box: number | null
  costo_bruto: number | null
  cantidad: number
  oc_id: number | null
  consumed_at: string | null
  created_at?: string | null
}

export interface CreatePurchaseManualItemPayload {
  company_id: number
  office_id: number
  supplier_id: number
  product_type_name?: string | null
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  units_per_box?: number | null
  costo_bruto?: number | null
  cantidad: number
}

export interface GeneratePurchaseOrderPayload {
  company_id: number
  office_id: number
  supplier_id: number
  fecha_emision?: string | null
  fecha_entrega?: string | null
  forma_pago?: string | null
  responsable?: string | null
  observacion?: string | null
  manual_ids?: number[] | null
}

export interface ProductMasterRow {
  id: number
  barcode: string
  sku: string | null
  product_id?: number | null
  variant_id?: number | null
  product_name: string | null
  variant_name: string | null
  product_type: string | null
  has_catalog_photo?: boolean
  stock_consolidated?: number | null
  stock_companies?: number | null
  stock_partial?: boolean | null
  stock_shared_barcode?: boolean | null
  stock_updated_at?: string | null
  supplier_id: number | null
  units_per_box?: number | null
  weight_box_kg?: number | null
  height_cm?: number | null
  width_cm?: number | null
  length_cm?: number | null
  weight_unit_kg?: number | null
  volume_m3?: number | null
  logistics_completed?: boolean
  last_bsale_sync_at?: string | null
  is_active: boolean
  created_at?: string | null
  updated_at?: string | null
}

/** Lista de precios activa (GET /price-lists) */
export interface PriceListRef {
  id: number
  name: string
}

/** Fila de bsale.margin_analysis_view (GET /margin-analysis-view) */
export interface MarginAnalysisViewRow {
  company_id: number
  product_type_id?: number | null
  product_type_name?: string | null
  product_name: string | null
  variant_id: number
  variant_name: string | null
  barcode?: string | null
  sku: string | null
  price_list_id: number
  price_list_name?: string | null
  stock_quantity?: number | string | null
  price: number | string | null
  cost: number | string | null
  margin_value?: number | string | null
  margin_percent: number | string | null
  min_margin_percent: number | string | null
  margin_diff?: number | string | null
  status: string
}

export function getAuthHeaders(): HeadersInit {
  const token = typeof window !== "undefined" ? localStorage.getItem("token") : null
  return {
    "Content-Type": "application/json",
    ...(token ? { Authorization: `Bearer ${token}` } : {}),
  }
}

/** Empresa seleccionada en localStorage (login / contexto dashboard). */
export function getStoredCompanyId(): number | null {
  if (typeof window === "undefined") return null
  const raw = localStorage.getItem("company_id")
  if (!raw) return null
  const n = parseInt(raw, 10)
  return Number.isFinite(n) && n > 0 ? n : null
}

function getCompanyId(): number | null {
  return getStoredCompanyId()
}

// Helper function to check if error is a network error
function isNetworkError(error: unknown): boolean {
  return (
    error instanceof TypeError &&
    (error.message.includes("Failed to fetch") ||
      error.message.includes("NetworkError") ||
      error.message.includes("Network request failed"))
  )
}

function toNetworkAwareError(error: unknown): unknown {
  return isNetworkError(error) ? new Error(NETWORK_ERROR_MESSAGE) : error
}

const LOGIN_TIMEOUT_MS = 25_000
const LOGIN_TIMEOUT_MESSAGE = "El servidor tardó demasiado en responder. Vuelve a intentarlo en un momento."

function loginHttpError(status: number): string {
  if (status === 401) return "Credenciales inválidas"
  if (status === 403) return "Acceso denegado (403). Consulta tus permisos con administración."
  if (status === 429) return "Demasiados intentos (429). Espera unos minutos antes de volver a intentar."
  if (status === 408 || status === 504 || status === 524) {
    return `${LOGIN_TIMEOUT_MESSAGE} (${status})`
  }
  if (status >= 500) {
    return `El servicio de acceso no está disponible (${status}). Vuelve a intentarlo en un momento.`
  }
  return `No se pudo iniciar sesión (${status}). Vuelve a intentarlo.`
}

export async function login(email: string, password: string): Promise<LoginResponse> {
  // El límite también debe cubrir una respuesta que se interrumpa tras las cabeceras.
  const controller = new AbortController()
  const timeout = setTimeout(() => controller.abort(), LOGIN_TIMEOUT_MS)
  let res: Response
  let data: Partial<LoginResponse> | undefined
  try {
    res = await fetch(`${API_URL}/login`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ email, password }),
      signal: controller.signal,
    })
    if (res.ok) data = await res.json()
  } catch (error) {
    if (controller.signal.aborted || (error instanceof Error && error.name === "TimeoutError")) {
      throw new Error(LOGIN_TIMEOUT_MESSAGE)
    }
    if (error instanceof SyntaxError) throw new Error("Respuesta de autenticación inválida")
    throw new Error(NETWORK_ERROR_MESSAGE)
  } finally {
    clearTimeout(timeout)
  }
  if (!res.ok) throw new Error(loginHttpError(res.status))
  if (!data?.token || typeof data.token !== "string") {
    throw new Error("Respuesta de autenticación inválida")
  }
  return data as LoginResponse
}

export async function getAuthMe(): Promise<AuthMeResponse> {
  let res: Response
  try {
    // Bearer: localStorage.token vía getAuthHeaders — sin fallback de rol.
    res = await fetch(`${API_URL}/auth/me`, {
      headers: getAuthHeaders(),
      cache: "no-store",
    })
  } catch (error) {
    const mapped = toNetworkAwareError(error)
    throw mapped instanceof Error ? mapped : new Error(NETWORK_ERROR_MESSAGE)
  }
  if (!res.ok) {
    if (res.status === 401) {
      throw new Error("Sesión no válida o autenticación requerida (401)")
    }
    throw new Error(`No se pudo cargar el perfil de permisos (${res.status})`)
  }
  return res.json()
}

export async function getCompanies(): Promise<Company[]> {
  try {
    const res = await fetch(`${API_URL}/companies`, {
      headers: getAuthHeaders(),
    })
    if (!res.ok) {
      throw new Error("Error al cargar empresas")
    }
    return res.json()
  } catch (error) {
    throw toNetworkAwareError(error)
  }
}

export async function getMarginSummary(): Promise<MarginSummary> {
  try {
    const companyId = getCompanyId()
    const res = await fetch(`${API_URL}/margin-summary?company_id=${companyId}`, {
      headers: getAuthHeaders(),
    })
    if (!res.ok) {
      throw new Error("Error al cargar resumen de márgenes")
    }
    return res.json()
  } catch (error) {
    throw toNetworkAwareError(error)
  }
}

export async function getMarginAlerts(): Promise<MarginAlert[]> {
  try {
    const companyId = getCompanyId()
    const res = await fetch(`${API_URL}/margin-alerts?company_id=${companyId}`, {
      headers: getAuthHeaders(),
    })
    if (!res.ok) {
      throw new Error("Error al cargar alertas")
    }
    return res.json()
  } catch (error) {
    throw toNetworkAwareError(error)
  }
}

export async function getMarginAnalysis(): Promise<MarginProduct[]> {
  try {
    const companyId = getCompanyId()
    const res = await fetch(`${API_URL}/margin-analysis?company_id=${companyId}`, {
      headers: getAuthHeaders(),
    })
    if (!res.ok) {
      throw new Error("Error al cargar análisis de márgenes")
    }
    return res.json()
  } catch (error) {
    throw toNetworkAwareError(error)
  }
}

export async function getPriceLists(
  companyId: number | null | undefined,
): Promise<PriceListRef[]> {
  if (companyId == null) {
    return []
  }
  const id = typeof companyId === "number" ? companyId : Number(companyId)
  if (!Number.isFinite(id) || id <= 0) {
    return []
  }

  const res = await fetch(
    `${API_URL}/price-lists?company_id=${encodeURIComponent(String(id))}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    throw new Error("Error al cargar listas de precios")
  }
  const data = await res.json()
  return Array.isArray(data) ? data : []
}

export async function getMarginAnalysisView(
  companyId: number,
  priceListId?: number | null,
): Promise<MarginAnalysisViewRow[]> {
  const qs = new URLSearchParams({ company_id: String(companyId) })
  if (priceListId != null && !Number.isNaN(priceListId)) {
    qs.set("price_list_id", String(priceListId))
  }
  const res = await fetch(`${API_URL}/margin-analysis-view?${qs.toString()}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    throw new Error("Error al cargar análisis de márgenes (vista)")
  }
  const data = await res.json()
  return Array.isArray(data) ? data : []
}

/** Fila canónica de control de precios por lista (GET /price-list-control). */
export type PriceListControlRowApi = Record<string, unknown>

export type PriceListControlResponse = {
  items: PriceListControlRowApi[]
  summary: Record<string, unknown>
}

/** Control actual variante × lista (sin ventas). Preferido por /margins. */
export async function getPriceListControl(
  companyId: number,
  priceListId?: number | null,
): Promise<PriceListControlResponse> {
  const qs = new URLSearchParams({ company_id: String(companyId) })
  if (priceListId != null && !Number.isNaN(priceListId)) {
    qs.set("price_list_id", String(priceListId))
  }
  const res = await fetch(`${API_URL}/price-list-control?${qs.toString()}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    throw new Error("Error al cargar control de precios por lista")
  }
  const data = await res.json()
  return {
    items: Array.isArray(data?.items) ? data.items : Array.isArray(data) ? data : [],
    summary: (data?.summary as Record<string, unknown>) ?? {},
  }
}

export type MarginRuleRow = {
  id: number
  company_id: number
  company_name?: string | null
  price_list_id: number
  price_list_name?: string | null
  product_type_id?: number | null
  product_type_name?: string | null
  min_margin: number
  max_margin: number
  active: boolean
  notes?: string | null
  rule_key: string
}

export async function getMarginRules(params?: {
  company_id?: number
  price_list_id?: number
  product_type_id?: number
  active?: "all" | "active" | "inactive"
}): Promise<{ items: MarginRuleRow[]; count: number }> {
  const qs = new URLSearchParams()
  if (params?.company_id != null) qs.set("company_id", String(params.company_id))
  if (params?.price_list_id != null) qs.set("price_list_id", String(params.price_list_id))
  if (params?.product_type_id != null) qs.set("product_type_id", String(params.product_type_id))
  if (params?.active === "active") qs.set("active", "true")
  else if (params?.active === "inactive") qs.set("active", "false")
  else if (params?.active === "all") qs.set("active", "all")
  const res = await fetch(`${API_URL}/margin-rules?${qs}`, { headers: getAuthHeaders() })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar reglas de margen")
  }
  return res.json() as Promise<{ items: MarginRuleRow[]; count: number }>
}

export async function patchMarginRule(
  ruleId: number,
  body: {
    min_margin: number
    max_margin: number
    active: boolean
    notes?: string | null
  },
): Promise<{ item: MarginRuleRow; warnings?: string[] }> {
  const res = await fetch(`${API_URL}/margin-rules/${ruleId}`, {
    method: "PATCH",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al guardar regla")
  }
  return res.json() as Promise<{ item: MarginRuleRow; warnings?: string[] }>
}

export async function downloadMarginRulesExcel(params?: {
  company_id?: number
  price_list_id?: number
  product_type_id?: number
  active?: "all" | "active" | "inactive"
}): Promise<void> {
  const qs = new URLSearchParams()
  if (params?.company_id != null) qs.set("company_id", String(params.company_id))
  if (params?.price_list_id != null) qs.set("price_list_id", String(params.price_list_id))
  if (params?.product_type_id != null) qs.set("product_type_id", String(params.product_type_id))
  if (params?.active === "active") qs.set("active", "true")
  else if (params?.active === "inactive") qs.set("active", "false")
  const res = await fetch(`${API_URL}/margin-rules/export?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al exportar reglas")
  }
  const blob = await res.blob()
  const cd = res.headers.get("Content-Disposition")
  const m = cd?.match(/filename="([^"]+)"/)
  const name = m?.[1] ?? "politica_margenes.xlsx"
  const url = URL.createObjectURL(blob)
  const a = document.createElement("a")
  a.href = url
  a.download = name
  a.click()
  URL.revokeObjectURL(url)
}

export async function getProductsWithoutCost(): Promise<ProductWithoutCost[]> {
  try {
    const companyId = getCompanyId()
    const res = await fetch(`${API_URL}/products-without-cost?company_id=${companyId}`, {
      headers: getAuthHeaders(),
    })
    if (!res.ok) {
      throw new Error("Error al cargar productos sin costo")
    }
    return res.json()
  } catch (error) {
    throw toNetworkAwareError(error)
  }
}

/** Cliente del rutero para mapa (API /distribuidora/mapa). */
export interface DistribuidoraMapaCliente {
  bsale_id: number
  first_name: string | null
  last_name: string | null
  nombre_fantasia: string | null
  phone: string | null
  vendedor: string | null
  /** Día efectivo de ruta (incluye sábado extra vía `dia_extra`). */
  dia_operativo?: string | null
  dia_atencion: string | null
  dia_extra: string | null
  municipality: string | null
  lat: number
  lon: number
  tipo_atencion: string | null
  orden_ruta: number | null
  orden_manual: number | null
}

export interface DistribuidoraPuntoBase {
  vendedor: string | null
  nombre: string | null
  lat: number
  lon: number
}

export async function getDistribuidoraMapa(): Promise<{
  clientes: DistribuidoraMapaCliente[]
  bases: DistribuidoraPuntoBase[]
  /** Días operativos distintos (lun–dom; sábado extra incluido como Sabado). */
  dias_atencion?: string[]
  /** Códigos vendedor normalizados (minúsculas, sin espacios extremos), distintos en rutero activo. */
  vendedores?: string[]
}> {
  const res = await fetch(`${API_URL}/distribuidora/mapa`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar mapa del rutero")
  }
  return res.json()
}

/** Guarda orden de visita manual (bsale.rutero.orden_manual). */
export async function postDistribuidoraOrdenManual(body: {
  cliente_id: number
  orden_manual: number
}): Promise<void> {
  const res = await fetch(`${API_URL}/distribuidora/orden-manual`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo guardar el orden manual")
  }
}

/** Limpia orden_manual para vendedor+día (vuelve a optimización ORS). */
export async function postDistribuidoraOrdenManualReset(body: {
  vendedor: string
  dia: string
}): Promise<void> {
  const res = await fetch(`${API_URL}/distribuidora/orden-manual/reset`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo limpiar el orden manual")
  }
}

/** Respuesta de POST /distribuidora/optimizar-ruta (misma forma que ruta-detalle o `{ error }`). */
export type DistribuidoraOptimizarRutaJson = Record<string, unknown>

export async function postDistribuidoraOptimizarRuta(body: {
  vendedor: string
  dia: string
  /** Primer índice 0-based del tramo a reordenar; visitas 0..k-1 quedan fijas (omitir = toda la ruta). */
  bloque_hasta_indice?: number | null
  /** Minutos de atención por visita para el total real (si no se envía, usa default del servidor). */
  tiempo_por_cliente_min?: number | null
}): Promise<DistribuidoraOptimizarRutaJson> {
  const res = await fetch(`${API_URL}/distribuidora/optimizar-ruta`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo optimizar la ruta")
  }
  return res.json()
}

/** POST /distribuidora/optimizar-ruta-desde — misma forma que optimizar-ruta o `{ error }`. */
export async function postDistribuidoraOptimizarRutaDesde(body: {
  vendedor: string
  dia: string
  desde_indice: number
  tiempo_por_cliente_min?: number | null
}): Promise<DistribuidoraOptimizarRutaJson> {
  const res = await fetch(`${API_URL}/distribuidora/optimizar-ruta-desde`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo reoptimizar la ruta")
  }
  return res.json()
}

export async function postDistribuidoraOrdenManualBulk(
  items: { id: number; orden_manual: number }[],
): Promise<void> {
  const res = await fetch(`${API_URL}/distribuidora/orden-manual-bulk`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(items),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo guardar el orden")
  }
}

/** Respuesta de GET /distribuidora/ruta-detalle (éxito o cuerpo con `error`). */
export type DistribuidoraRutaDetalleJson = Record<string, unknown>

export function isDistribuidoraRutaDetalleOk(
  d: DistribuidoraRutaDetalleJson,
): d is DistribuidoraRutaDetalleJson & {
  vendedor: string
  dia: string
  km_totales: number
  minutos_totales: number
  clientes: unknown[]
} {
  if (!d || typeof d !== "object") return false
  const hasClientes = Array.isArray(d.clientes) && d.clientes.length > 0
  if ("error" in d && d.error && !hasClientes) return false
  if (!("km_totales" in d) || !("minutos_totales" in d) || !("clientes" in d)) return false
  if (!Array.isArray(d.clientes)) return false
  return true
}

export async function getDistribuidoraRutaDetalle(
  vendedor: string,
  dia: string,
  signal?: AbortSignal,
): Promise<DistribuidoraRutaDetalleJson> {
  const qs = new URLSearchParams({ vendedor, dia })
  const res = await fetch(`${API_URL}/distribuidora/ruta-detalle?${qs}`, {
    headers: getAuthHeaders(),
    signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar ruta detalle")
  }
  return res.json()
}

/** GET /distribuidora/ruta-sugerencias — swaps adyacentes que mejoran distancia local (Haversine). */
export type DistribuidoraRutaSugerenciaJson = {
  id: string
  tipo: string
  indice_a: number
  indice_b: number
  orden_visita_a: number
  orden_visita_b: number
  bsale_id_a: number
  bsale_id_b: number
  nombre_a: string
  nombre_b: string
  delta_km: number
  mensaje: string
}

export type DistribuidoraRutaSugerenciasResponse = {
  vendedor: string
  dia: string
  metrica: string
  min_delta_km: number
  sugerencias: DistribuidoraRutaSugerenciaJson[]
  nota?: string
  error?: string
}

export async function getDistribuidoraRutaSugerencias(
  vendedor: string,
  dia: string,
  options?: { minDeltaKm?: number; signal?: AbortSignal },
): Promise<DistribuidoraRutaSugerenciasResponse> {
  const qs = new URLSearchParams({ vendedor, dia })
  if (options?.minDeltaKm != null) qs.set("min_delta_km", String(options.minDeltaKm))
  const res = await fetch(`${API_URL}/distribuidora/ruta-sugerencias?${qs}`, {
    headers: getAuthHeaders(),
    signal: options?.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar sugerencias de ruta")
  }
  return res.json() as Promise<DistribuidoraRutaSugerenciasResponse>
}

/** GET /distribuidora/resumen-vendedor — rutas por día para un vendedor. */
export type DistribuidoraResumenDiaJson = {
  dia: string
  color: string
  km_totales: number
  minutos_totales: number
  clientes_count: number
  geometry: unknown
  base: unknown
  clientes: unknown[]
  alerta_calidad?: boolean
  km_por_cliente?: number
}

export type DistribuidoraResumenVendedorJson = {
  vendedor: string
  dias: DistribuidoraResumenDiaJson[]
  km_total_semana: number
  min_total_semana: number
  clientes_total_semana: number
  promedio_km_por_dia: number
  km_dia_mas_largo: number
  km_dia_mas_corto: number
}

export async function getDistribuidoraResumenVendedor(
  vendedor: string,
  signal?: AbortSignal,
): Promise<DistribuidoraResumenVendedorJson> {
  const qs = new URLSearchParams({ vendedor })
  const res = await fetch(`${API_URL}/distribuidora/resumen-vendedor?${qs}`, {
    headers: getAuthHeaders(),
    signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar resumen vendedor")
  }
  return res.json() as Promise<DistribuidoraResumenVendedorJson>
}

/** Fila de GET /distribuidora/orders/purchase (vista enriquecida + seller). */
export type DistribuidoraPurchaseOrder = {
  document_id: number
  number?: number | null
  client_id?: number | null
  user_id?: number | null
  seller_id?: number | null
  /** Vendedor original (sync sellers.json); no depende del ``user_id`` del documento. */
  seller_name?: string | null
  emission_date?: string | null
  total_amount?: number | null
  municipality?: string | null
  city?: string | null
  address?: string | null
  nombre_fantasia?: string | null
  forma_pago?: string | null
  observaciones?: string | null
  is_invoiced?: boolean | null
  /** FACTURADA_CONFIRMADA | PROBABLE_FACTURADA_* | PENDIENTE. */
  purchase_status?: string | null
  estado_real?: string | null
  oc_number?: number | null
  oc_client_name?: string | null
  associated_document_label?: string | null
  display_score?: number | null
  candidate_number?: number | null
  candidate_document_type?: number | null
  candidate_document_type_label?: string | null
  score?: number | null
  match_products_pct?: number | null
  probable_document_id?: number | null
  probable_document_type_id?: number | null
  probable_number?: number | null
  probable_score?: number | null
  probable_tier?: string | null
  invoicing_number?: number | null
  invoicing_document_type_id?: number | null
  /** Nombre a mostrar: prioriza ``seller_name`` en API. */
  seller?: string | null
  [key: string]: unknown
}

export type DistribuidoraOrdersPurchaseResponse = {
  items: DistribuidoraPurchaseOrder[]
  limit: number
  offset: number
  has_more: boolean
  next_offset: number | null
}

export async function getDistribuidoraOrdersPurchase(params: {
  emission_date_from: string
  emission_date_to: string
  only_not_invoiced?: boolean
  /** confirmed | probable | pending */
  invoice_status?: string
  user_id?: number
  delivery_search?: string
  municipality?: string
  limit?: number
  offset?: number
  signal?: AbortSignal
}): Promise<DistribuidoraOrdersPurchaseResponse> {
  const qs = new URLSearchParams()
  qs.set("emission_date_from", params.emission_date_from)
  qs.set("emission_date_to", params.emission_date_to)
  if (params.only_not_invoiced) qs.set("only_not_invoiced", "true")
  if (params.invoice_status?.trim())
    qs.set("invoice_status", params.invoice_status.trim())
  if (params.user_id != null) qs.set("user_id", String(params.user_id))
  if (params.delivery_search?.trim())
    qs.set("delivery_search", params.delivery_search.trim())
  if (params.municipality?.trim())
    qs.set("municipality", params.municipality.trim())
  qs.set("limit", String(params.limit ?? 100))
  qs.set("offset", String(params.offset ?? 0))
  const res = await fetchDistinguishingTimeout(
    `${API_URL}/distribuidora/orders/purchase?${qs}`,
    {
    headers: getAuthHeaders(),
    signal: params.signal,
    },
    ORDERS_PURCHASE_FETCH_TIMEOUT_MS,
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar órdenes de compra")
  }
  return res.json() as Promise<DistribuidoraOrdersPurchaseResponse>
}

export type DistribuidoraDispatchPrepMunicipalityRow = {
  municipality: string
  clientes_unicos: number
  pedidos: number
  total_ventas: number
}

export type DistribuidoraDispatchPrepByMunicipalityResponse = {
  items: DistribuidoraDispatchPrepMunicipalityRow[]
}

export async function getDistribuidoraDispatchPrepByMunicipality(params: {
  emission_date_from: string
  emission_date_to: string
  only_not_invoiced?: boolean
  day_filter?: string | null
  /** Máximo de comunas (grupos); default 250, máx. 300 en API. */
  limit?: number
  signal?: AbortSignal
}): Promise<DistribuidoraDispatchPrepByMunicipalityResponse> {
  const qs = new URLSearchParams()
  qs.set("emission_date_from", params.emission_date_from)
  qs.set("emission_date_to", params.emission_date_to)
  if (params.only_not_invoiced === false) qs.set("only_not_invoiced", "false")
  if (params.day_filter?.trim()) qs.set("day_filter", params.day_filter.trim())
  if (params.limit != null) qs.set("limit", String(params.limit))
  const res = await fetch(
    `${API_URL}/distribuidora/orders/dispatch-prep/by-municipality?${qs}`,
    { headers: getAuthHeaders(), signal: params.signal },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar resumen por comuna")
  }
  return res.json() as Promise<DistribuidoraDispatchPrepByMunicipalityResponse>
}

export type DistribuidoraDispatchPrepPaginatedMeta = {
  has_more: boolean
  limit: number
  offset: number
  range_days?: number
  wide_range?: boolean
  warning?: string | null
}

export type DistribuidoraDispatchPrepObservacionesResponse =
  DistribuidoraDispatchPrepPaginatedMeta & {
  items: string[]
}

export async function getDistribuidoraDispatchPrepObservaciones(params: {
  emission_date_from: string
  emission_date_to: string
  only_not_invoiced?: boolean
  day_filter?: string | null
  limit?: number
  offset?: number
  signal?: AbortSignal
}): Promise<DistribuidoraDispatchPrepObservacionesResponse> {
  const qs = new URLSearchParams()
  qs.set("emission_date_from", params.emission_date_from)
  qs.set("emission_date_to", params.emission_date_to)
  if (params.only_not_invoiced === false) qs.set("only_not_invoiced", "false")
  if (params.day_filter?.trim()) qs.set("day_filter", params.day_filter.trim())
  qs.set("limit", String(params.limit ?? 100))
  if (params.offset != null) qs.set("offset", String(params.offset))
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/orders/dispatch-prep/observaciones?${qs}`,
    { headers: getAuthHeaders(), signal: params.signal, cache: "no-store" },
    DISPATCH_PREP_FETCH_TIMEOUT_MS,
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar observaciones")
  }
  return res.json() as Promise<DistribuidoraDispatchPrepObservacionesResponse>
}

export type DistribuidoraDispatchPrepPlanningRow = {
  peso_fuente?: string | null
  document_id: number
  oc?: number | null
  client_id?: number | null
  nombre_fantasia?: string | null
  municipality?: string | null
  direccion?: string | null
  seller_name?: string | null
  total_amount?: number | null
  weight_kg?: number | null
  peso_total_kg?: number | null
  weight?: {
    value_kg?: number | null
    status?: "calculated" | "manual" | "partial" | "unavailable" | "loading" | "error" | string | null
    source?: string | null
    reason?: string | null
  } | null
  productos_sin_peso?: number | null
  productos_manuales?: number | null
  productos_estimados?: number | null
  porcentaje_cobertura_peso?: number | null
  has_georef?: boolean | null
  lat?: number | null
  lng?: number | null
  estado_real?: string | null
  purchase_status?: string | null
  associated_document_label?: string | null
  display_score?: number | null
  probable_score?: number | null
  probable_tier?: string | null
  observaciones?: string | null
  dia_entrega_detectado?: string | null
  dia_entrega_label?: string | null
  dia_entrega_fuente?: string | null
  last_bs_update?: string | null
  last_erp_update?: string | null
  bsale_updated_pending?: boolean | null
}

export type DistribuidoraDispatchPrepPlanningRowsResponse =
  DistribuidoraDispatchPrepPaginatedMeta & {
  items: DistribuidoraDispatchPrepPlanningRow[]
}

export async function getDistribuidoraDispatchPrepPlanningRows(params: {
  emission_date_from: string
  emission_date_to: string
  only_not_invoiced?: boolean
  day_filter?: string | null
  search?: string | null
  order_number?: number | null
  customer_name?: string | null
  seller_name?: string | null
  limit?: number
  offset?: number
  signal?: AbortSignal
}): Promise<DistribuidoraDispatchPrepPlanningRowsResponse> {
  const qs = new URLSearchParams()
  qs.set("emission_date_from", params.emission_date_from)
  qs.set("emission_date_to", params.emission_date_to)
  if (params.only_not_invoiced === false) qs.set("only_not_invoiced", "false")
  if (params.day_filter?.trim()) qs.set("day_filter", params.day_filter.trim())
  if (params.search?.trim()) qs.set("search", params.search.trim())
  if (params.order_number != null && Number.isFinite(params.order_number)) {
    qs.set("order_number", String(params.order_number))
  }
  if (params.customer_name?.trim()) qs.set("customer_name", params.customer_name.trim())
  if (params.seller_name?.trim()) qs.set("seller_name", params.seller_name.trim())
  qs.set("limit", String(params.limit ?? 100))
  if (params.offset != null) qs.set("offset", String(params.offset))
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/orders/dispatch-prep/planning-rows?${qs}`,
    { headers: getAuthHeaders(), signal: params.signal, cache: "no-store" },
    DISPATCH_PREP_FETCH_TIMEOUT_MS,
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar pre-planificación")
  }
  return res.json() as Promise<DistribuidoraDispatchPrepPlanningRowsResponse>
}

export type DistribuidoraPlanningLiveMetrics = {
  document_id: number
  oc?: number | null
  client_id?: number | null
  nombre_fantasia?: string | null
  municipality?: string | null
  city?: string | null
  address?: string | null
  total_amount?: number | null
  weight_kg?: number | null
  peso_total_kg?: number | null
  weight?: {
    value_kg?: number | null
    status?: string | null
    source?: string | null
    reason?: string | null
  } | null
  productos_sin_peso?: number | null
  porcentaje_cobertura_peso?: number | null
  cantidad_unidades?: number | null
  cantidad_cajas?: number | null
  observaciones?: string | null
  dia_entrega_detectado?: string | null
  dia_entrega_label?: string | null
  last_bs_update?: string | null
  last_erp_update?: string | null
  bsale_updated_pending?: boolean | null
  has_georef?: boolean | null
  lat?: number | null
  lng?: number | null
}

export async function getDistribuidoraPlanningLiveMetrics(params: {
  documentIds: number[]
  signal?: AbortSignal
}): Promise<{ items: DistribuidoraPlanningLiveMetrics[] }> {
  const ids = params.documentIds.filter((x) => Number.isFinite(x) && x > 0)
  if (ids.length === 0) return { items: [] }
  const qs = new URLSearchParams()
  qs.set("ids", ids.join(","))
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/orders/dispatch-prep/planning-rows/live?${qs}`,
    {
      headers: getAuthHeaders(),
      signal: params.signal,
    },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al refrescar métricas live")
  }
  return res.json() as Promise<{ items: DistribuidoraPlanningLiveMetrics[] }>
}

export type DistribuidoraTruck = {
  id: number
  name: string
  plate: string
  max_weight_kg: number
  km_per_liter?: number
  fuel_type?: string
}

export function distribuidoraTruckCapacityLabel(
  t: Pick<DistribuidoraTruck, "name" | "max_weight_kg">,
): string {
  return `${t.name} (${t.max_weight_kg} kg)`
}

export async function getDistribuidoraTrucks(params?: {
  signal?: AbortSignal
}): Promise<{ items: DistribuidoraTruck[] }> {
  const res = await fetch(`${API_URL}/distribuidora/trucks`, {
    headers: getAuthHeaders(),
    signal: params?.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar camiones")
  }
  return res.json() as Promise<{ items: DistribuidoraTruck[] }>
}

/** POST /distribuidora/sync-orders (200 síncrono) | /distribuidora/sync-sales (202 ``queued`` o error). */
export type DistribuidoraTypedSyncResponse = {
  ok: boolean
  status?: string
  stats?: Record<string, unknown>
  error?: string
  /** Solo sync-orders (respuesta 200). */
  orders_processed?: number
  /** Filas insertadas en ``document_related`` tras sync-orders. */
  related_processed?: number
  message?: string
}

function _detailFromBody(data: unknown): string | undefined {
  if (!data || typeof data !== "object") return undefined
  const d = (data as { detail?: unknown }).detail
  if (typeof d === "string") return d
  if (Array.isArray(d) && d.length && typeof d[0] === "object" && d[0] !== null) {
    const msg = (d[0] as { msg?: unknown }).msg
    if (typeof msg === "string") return msg
  }
  return undefined
}

export async function postDistribuidoraSyncOrders(params?: {
  signal?: AbortSignal
}): Promise<DistribuidoraTypedSyncResponse> {
  const res = await fetch(`${API_URL}/distribuidora/sync-orders`, {
    method: "POST",
    headers: getAuthHeaders(),
    signal: params?.signal,
  })
  const data = (await res.json().catch(() => ({}))) as Record<string, unknown>
  if (res.status === 409) {
    return {
      ok: false,
      error: _detailFromBody(data) ?? "sync_en_curso",
    }
  }
  if (!res.ok) {
    return {
      ok: false,
      error: _detailFromBody(data) ?? `HTTP ${res.status}`,
    }
  }
  const st = typeof data.status === "string" ? data.status : undefined
  const orders_processed =
    typeof data.orders_processed === "number" ? data.orders_processed : undefined
  const related_processed =
    typeof data.related_processed === "number" ? data.related_processed : undefined
  const message = typeof data.message === "string" ? data.message : undefined
  return {
    ok: true,
    status:
      st ??
      (res.status === 200
        ? "complete"
        : res.status === 202
          ? "queued"
          : undefined),
    orders_processed,
    related_processed,
    message,
    stats: data.stats as Record<string, unknown> | undefined,
  }
}

/** GET /distribuidora/sync-status — cursores ``sync_process_cursor`` + último ``sync_logs`` por proceso. */
export type DistribuidoraSyncStatusBranch = {
  last_run: string | null
  processed: number
  visibles?: number
  ocultas?: number
  boletas?: number
  facturas?: number
  nc?: number
  monto_neto?: number
  status: "ok" | "running" | "error"
}

export type DistribuidoraLiveSyncLayerStatus = {
  label: string
  last_success_at: string | null
  status: string
  items_processed?: number
  error_summary?: string | null
  last_window_from?: string | null
  last_window_to?: string | null
}

export type DistribuidoraSyncStatusResponse = {
  orders: DistribuidoraSyncStatusBranch
  sales: DistribuidoraSyncStatusBranch
  sync_lock_active: boolean
  live_sync?: {
    documents_live?: DistribuidoraLiveSyncLayerStatus
    details_live?: DistribuidoraLiveSyncLayerStatus
    related_live?: DistribuidoraLiveSyncLayerStatus
    probable_live?: DistribuidoraLiveSyncLayerStatus
  }
  live_sync_global_busy?: boolean
}

export type DistribuidoraLiveSyncNowResponse = {
  ok: boolean
  status: string
  message?: string
  started_at?: string
  finished_at?: string
  duration_seconds?: number
  documents?: Record<string, unknown>
  details?: Record<string, unknown>
  related?: Record<string, unknown>
  probable_matches?: Record<string, unknown>
}

export async function getDistribuidoraSyncStatus(params?: {
  signal?: AbortSignal
}): Promise<DistribuidoraSyncStatusResponse> {
  const res = await fetch(`${API_URL}/distribuidora/sync-status`, {
    method: "GET",
    headers: getAuthHeaders(),
    signal: params?.signal,
  })
  if (!res.ok) {
    const t = await res.text().catch(() => "")
    throw new Error(t || `HTTP ${res.status}`)
  }
  return res.json() as Promise<DistribuidoraSyncStatusResponse>
}

/** POST /distribuidora/sync/live-now — cadena sync live on-demand. */
export async function postDistribuidoraSyncLiveNow(params?: {
  signal?: AbortSignal
}): Promise<DistribuidoraLiveSyncNowResponse> {
  const res = await fetch(`${API_URL}/distribuidora/sync/live-now`, {
    method: "POST",
    headers: getAuthHeaders(),
    signal: params?.signal,
  })
  const data = (await res.json().catch(() => ({}))) as DistribuidoraLiveSyncNowResponse
  if (res.status === 409) {
    return {
      ok: false,
      status: "already_running",
      message:
        data.message ?? "Ya hay una sincronización en ejecución",
    }
  }
  if (!res.ok) {
    return {
      ok: false,
      status: "error",
      message:
        typeof data === "object" && data && "detail" in data
          ? String((data as { detail?: unknown }).detail)
          : `HTTP ${res.status}`,
    }
  }
  return { ...data, ok: data.ok !== false }
}

export async function postDistribuidoraSyncSales(params?: {
  signal?: AbortSignal
}): Promise<DistribuidoraTypedSyncResponse> {
  const res = await fetch(`${API_URL}/distribuidora/sync-sales`, {
    method: "POST",
    headers: getAuthHeaders(),
    signal: params?.signal,
  })
  const data = (await res.json().catch(() => ({}))) as Record<string, unknown>
  if (res.status === 409) {
    return { ok: false, error: _detailFromBody(data) ?? "sync_en_curso" }
  }
  if (!res.ok) {
    return {
      ok: false,
      error: _detailFromBody(data) ?? `HTTP ${res.status}`,
    }
  }
  const st = typeof data.status === "string" ? data.status : undefined
  const orders_processed =
    typeof data.orders_processed === "number" ? data.orders_processed : undefined
  const related_processed =
    typeof data.related_processed === "number" ? data.related_processed : undefined
  const message = typeof data.message === "string" ? data.message : undefined
  return {
    ok: true,
    status:
      st ??
      (res.status === 200
        ? "complete"
        : res.status === 202
          ? "queued"
          : undefined),
    orders_processed,
    related_processed,
    message,
    stats: data.stats as Record<string, unknown> | undefined,
  }
}

function sleepMs(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => resolve(), ms)
    if (!signal) return
    const onAbort = () => {
      clearTimeout(t)
      reject(new DOMException("Aborted", "AbortError"))
    }
    if (signal.aborted) {
      clearTimeout(t)
      onAbort()
      return
    }
    signal.addEventListener("abort", onAbort, { once: true })
  })
}

/**
 * Tras un POST sync en background, espera a que ``sync-status`` refleje un nuevo ``last_run``
 * o estado error (polling).
 */
export async function waitDistribuidoraTypedSyncComplete(opts: {
  branch: "orders" | "sales"
  baselineLastRun: string | null
  timeoutMs?: number
  pollMs?: number
  signal?: AbortSignal
}): Promise<DistribuidoraSyncStatusResponse> {
  const { branch, baselineLastRun, timeoutMs = 180_000, pollMs = 2500, signal } = opts
  const deadline = Date.now() + timeoutMs
  const label = branch === "orders" ? "órdenes" : "ventas"
  while (Date.now() < deadline) {
    const s = await getDistribuidoraSyncStatus({ signal })
    const b = branch === "orders" ? s.orders : s.sales
    if (b.status === "error") {
      throw new Error(`El sync de ${label} terminó con error.`)
    }
    if (b.status === "running") {
      await sleepMs(pollMs, signal)
      continue
    }
    if ((b.last_run ?? null) !== (baselineLastRun ?? null)) {
      return s
    }
    await sleepMs(pollMs, signal)
  }
  throw new Error(
    `Tiempo de espera (${Math.round(timeoutMs / 1000)} s) esperando el sync de ${label}.`,
  )
}

/** Respuesta inmediata al encolar resync OC (el trabajo corre en background). */
export type DistribuidoraResyncOcStartResponse = {
  ok: boolean
  job_id?: string
  status?: string
  emission_date_from?: string
  emission_date_to?: string
  error?: string
}

export type DistribuidoraResyncOcJobStatusResponse = {
  ok: boolean
  job_id?: string
  status?: string
  processed_count?: number
  updated_count?: number
  error_count?: number
  message?: string
  emission_date_from?: string
  emission_date_to?: string
  started_at?: string | null
  finished_at?: string | null
  error?: string
}

/** POST /distribuidora/resync-oc — encola job; usar polling con ``getDistribuidoraResyncOcStatus``. */
export async function postDistribuidoraResyncOc(params?: {
  emission_date_from?: string
  emission_date_to?: string
  signal?: AbortSignal
}): Promise<DistribuidoraResyncOcStartResponse> {
  const body =
    params?.emission_date_from && params?.emission_date_to
      ? JSON.stringify({
          emission_date_from: params.emission_date_from,
          emission_date_to: params.emission_date_to,
        })
      : "{}"
  const res = await fetch(`${API_URL}/distribuidora/resync-oc`, {
    method: "POST",
    headers: {
      ...getAuthHeaders(),
      "Content-Type": "application/json",
    },
    body,
    signal: params?.signal,
  })
  const data = (await res.json().catch(() => ({}))) as DistribuidoraResyncOcStartResponse
  if (!res.ok) {
    return { ok: false, error: data?.error ?? `HTTP ${res.status}` }
  }
  return {
    ok: Boolean(data.ok),
    job_id: typeof data.job_id === "string" ? data.job_id : undefined,
    status: typeof data.status === "string" ? data.status : undefined,
    emission_date_from:
      typeof data.emission_date_from === "string" ? data.emission_date_from : undefined,
    emission_date_to:
      typeof data.emission_date_to === "string" ? data.emission_date_to : undefined,
    error: data.error,
  }
}

/** GET /distribuidora/resync-oc/status/{job_id} */
export async function getDistribuidoraResyncOcStatus(
  jobId: string,
  params?: { signal?: AbortSignal },
): Promise<DistribuidoraResyncOcJobStatusResponse> {
  const res = await fetch(
    `${API_URL}/distribuidora/resync-oc/status/${encodeURIComponent(jobId)}`,
    {
      method: "GET",
      headers: getAuthHeaders(),
      signal: params?.signal,
    },
  )
  const data = (await res.json().catch(() => ({}))) as DistribuidoraResyncOcJobStatusResponse
  if (!res.ok) {
    return { ok: false, error: data?.error ?? `HTTP ${res.status}` }
  }
  return {
    ok: Boolean(data.ok),
    job_id: typeof data.job_id === "string" ? data.job_id : undefined,
    status: typeof data.status === "string" ? data.status : undefined,
    processed_count:
      typeof data.processed_count === "number" ? data.processed_count : undefined,
    updated_count: typeof data.updated_count === "number" ? data.updated_count : undefined,
    error_count: typeof data.error_count === "number" ? data.error_count : undefined,
    message: typeof data.message === "string" ? data.message : undefined,
    emission_date_from:
      typeof data.emission_date_from === "string" ? data.emission_date_from : undefined,
    emission_date_to:
      typeof data.emission_date_to === "string" ? data.emission_date_to : undefined,
    started_at: data.started_at ?? null,
    finished_at: data.finished_at ?? null,
    error: data.error,
  }
}

const RESYNC_OC_POLL_MS = 2000

/** Poll hasta ``status`` done o error (o hasta ``AbortSignal``). */
export async function pollDistribuidoraResyncOcJobUntilTerminal(
  jobId: string,
  options: {
    signal?: AbortSignal
    onStatus?: (s: DistribuidoraResyncOcJobStatusResponse) => void
    intervalMs?: number
  } = {},
): Promise<DistribuidoraResyncOcJobStatusResponse> {
  const intervalMs = options.intervalMs ?? RESYNC_OC_POLL_MS
  for (;;) {
    if (options.signal?.aborted) {
      throw new DOMException("Aborted", "AbortError")
    }
    const st = await getDistribuidoraResyncOcStatus(jobId, { signal: options.signal })
    options.onStatus?.(st)
    if (!st.ok) return st
    const terminal = st.status === "done" || st.status === "error"
    if (terminal) return st
    await new Promise((r) => setTimeout(r, intervalMs))
  }
}

/** Fila de GET /distribuidora/planificacion/orders (OC tipo 33 + observaciones). */
export type DistribuidoraPlanificacionOrderRow = {
  document_id: number
  client_id?: number | null
  oc?: number | null
  nombre_fantasia?: string | null
  municipality?: string | null
  direccion?: string | null
  comuna?: string | null
  seller_name?: string | null
  total_amount?: number | null
  has_georef?: boolean | null
  lat?: number | null
  lng?: number | null
  observations?: string | null
  estado_real?: string | null
  purchase_status?: string | null
  associated_document_label?: string | null
  display_score?: number | null
  probable_score?: number | null
  probable_tier?: string | null
}

export async function getDistribuidoraPlanificacionOrders(params: {
  emission_date_from: string
  emission_date_to: string
  delivery_day?: string
  signal?: AbortSignal
}): Promise<{ items: DistribuidoraPlanificacionOrderRow[] }> {
  const qs = new URLSearchParams()
  qs.set("emission_date_from", params.emission_date_from)
  qs.set("emission_date_to", params.emission_date_to)
  if (params.delivery_day?.trim()) qs.set("delivery_day", params.delivery_day.trim())
  const res = await fetch(`${API_URL}/distribuidora/planificacion/orders?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar órdenes para planificación")
  }
  return res.json() as Promise<{ items: DistribuidoraPlanificacionOrderRow[] }>
}

export type OrsStopOrdered = {
  document_id: number
  stop_index: number
  lat: number
  lng: number
}

export type OrsRouteCostBreakdown = {
  fuel_clp: number
  ferry_clp: number
  toll_clp: number
  driver_clp: number
  crew_clp?: number
  bonus_clp?: number
  per_diem_clp?: number
  lodging_clp?: number
  total_clp: number
}

export type DistribuidoraPlanificacionOrsRoute = {
  camion: string
  truck_id?: number | null
  truck_name?: string | null
  distance_km: number
  duration_min: number
  geometry: { type: string; coordinates: number[][] }
  coordinates: number[][]
  stops_ordered?: OrsStopOrdered[]
  liters_estimated?: number
  fuel_cost_clp?: number
  km_per_liter_used?: number
  fuel_type?: string
  driver_count?: number
  assistant_count?: number
  driver_cost_clp?: number
  assistant_cost_clp?: number
  crew_cost_clp?: number
  cost_breakdown?: OrsRouteCostBreakdown
  includes_depot_return?: boolean
}

export type DistribuidoraPlanificacionOrsTotals = {
  distance_km: number
  duration_min: number
  liters_estimated: number
  fuel_cost_clp: number
  crew_cost_clp?: number
  total_cost_clp?: number
}

export type DistribuidoraPlanificacionCrewDefaults = {
  driver_cost_clp_per_trip: number
  assistant_cost_clp_per_trip: number
  bonus_clp_per_route?: number
  per_diem_clp_per_day?: number
  lodging_clp_per_night?: number
  enabled_modules?: string[]
}

export type DistribuidoraPlanificacionOrsResponse = {
  routes: DistribuidoraPlanificacionOrsRoute[]
  depot: { lat: number; lng: number }
  diesel_price_per_liter: number
  crew_defaults?: DistribuidoraPlanificacionCrewDefaults
  totals: DistribuidoraPlanificacionOrsTotals
}

export async function getDistribuidoraPlanificacionFuelConfig(params?: {
  signal?: AbortSignal
}): Promise<{ diesel_price_per_liter: number; depot: { lat: number; lng: number } }> {
  const res = await fetch(`${API_URL}/distribuidora/planificacion/fuel-config`, {
    headers: getAuthHeaders(),
    signal: params?.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar configuración combustible")
  }
  return res.json() as Promise<{
    diesel_price_per_liter: number
    depot: { lat: number; lng: number }
  }>
}

export async function putDistribuidoraPlanificacionFuelConfig(
  diesel_price_per_liter: number,
  params?: { signal?: AbortSignal },
): Promise<{ diesel_price_per_liter: number; depot: { lat: number; lng: number } }> {
  const res = await fetch(`${API_URL}/distribuidora/planificacion/fuel-config`, {
    method: "PUT",
    headers: getAuthHeaders(),
    body: JSON.stringify({ diesel_price_per_liter }),
    signal: params?.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al guardar configuración combustible")
  }
  return res.json() as Promise<{
    diesel_price_per_liter: number
    depot: { lat: number; lng: number }
  }>
}

export async function getDistribuidoraPlanificacionCrewConfig(params?: {
  signal?: AbortSignal
}): Promise<DistribuidoraPlanificacionCrewDefaults> {
  const res = await fetch(`${API_URL}/distribuidora/planificacion/crew-config`, {
    headers: getAuthHeaders(),
    signal: params?.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar tarifas de personal")
  }
  return res.json() as Promise<DistribuidoraPlanificacionCrewDefaults>
}

export type PlanificacionRouteCrewRow = {
  camion: string
  truck_id?: number | null
  driver_count: number
  assistant_count: number
  driver_cost_clp?: number
  assistant_cost_clp?: number
}

export async function getDistribuidoraPlanificacionRouteCrew(params: {
  planSessionId: string
  signal?: AbortSignal
}): Promise<{
  plan_session_id: string
  routes: PlanificacionRouteCrewRow[]
  defaults: DistribuidoraPlanificacionCrewDefaults
}> {
  const qs = new URLSearchParams({ plan_session_id: params.planSessionId })
  const res = await fetch(
    `${API_URL}/distribuidora/planificacion/route-crew?${qs}`,
    { headers: getAuthHeaders(), signal: params.signal },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar dotación de rutas")
  }
  return res.json() as Promise<{
    plan_session_id: string
    routes: PlanificacionRouteCrewRow[]
    defaults: DistribuidoraPlanificacionCrewDefaults
  }>
}

export async function putDistribuidoraPlanificacionRouteCrew(params: {
  planSessionId: string
  routes: PlanificacionRouteCrewRow[]
  signal?: AbortSignal
}): Promise<{
  plan_session_id: string
  routes: PlanificacionRouteCrewRow[]
  defaults: DistribuidoraPlanificacionCrewDefaults
}> {
  const res = await fetch(`${API_URL}/distribuidora/planificacion/route-crew`, {
    method: "PUT",
    headers: getAuthHeaders(),
    body: JSON.stringify({
      plan_session_id: params.planSessionId,
      routes: params.routes,
    }),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al guardar dotación de rutas")
  }
  return res.json() as Promise<{
    plan_session_id: string
    routes: PlanificacionRouteCrewRow[]
    defaults: DistribuidoraPlanificacionCrewDefaults
  }>
}

export type PlanificacionOperationalCostsRow = {
  plan_session_id: string
  truck_id: number
  ferry_clp: number
  per_diem_clp: number
  other_clp: number
  diesel_clp_per_liter?: number | null
}

export async function getDistribuidoraPlanificacionOperationalCosts(params: {
  planSessionId: string
  truckId: number
  signal?: AbortSignal
}): Promise<PlanificacionOperationalCostsRow> {
  const qs = new URLSearchParams({
    plan_session_id: params.planSessionId,
    truck_id: String(params.truckId),
  })
  const res = await fetch(
    `${API_URL}/distribuidora/planificacion/operational-costs?${qs}`,
    { headers: getAuthHeaders(), signal: params.signal },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar costos operacionales")
  }
  return res.json() as Promise<PlanificacionOperationalCostsRow>
}

export async function putDistribuidoraPlanificacionOperationalCosts(body: {
  plan_session_id: string
  truck_id: number
  ferry_clp: number
  per_diem_clp: number
  other_clp: number
  diesel_clp_per_liter?: number | null
  signal?: AbortSignal
}): Promise<PlanificacionOperationalCostsRow> {
  const res = await fetch(`${API_URL}/distribuidora/planificacion/operational-costs`, {
    method: "PUT",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
    signal: body.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al guardar costos operacionales")
  }
  return res.json() as Promise<PlanificacionOperationalCostsRow>
}

export async function postDistribuidoraPlanificacionOrsRoutes(params: {
  planSessionId?: string | null
  dieselPricePerLiter?: number | null
  routes: {
    camion: string
    truck_id?: number | null
    driver_count?: number
    assistant_count?: number
    stops: { document_id: number; lat: number; lng: number }[]
  }[]
  signal?: AbortSignal
}): Promise<DistribuidoraPlanificacionOrsResponse> {
  const body: Record<string, unknown> = { routes: params.routes }
  if (params.planSessionId?.trim()) {
    body.plan_session_id = params.planSessionId.trim()
  }
  if (params.dieselPricePerLiter != null && params.dieselPricePerLiter > 0) {
    body.diesel_price_per_liter = params.dieselPricePerLiter
  }
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/planificacion/ors-routes`,
    {
      method: "POST",
      headers: getAuthHeaders(),
      body: JSON.stringify(body),
      signal: params.signal,
    },
    ORS_FETCH_TIMEOUT_MS,
  ).catch((error: unknown) => {
    if (params.signal?.aborted) throw error
    throw new OrsUnavailableError("No hubo respuesta del servicio de rutas. Revisa la conexión.")
  })
  if (!res.ok) {
    // El proxy del ERP y Cloudflare pueden devolver HTML en errores 502.
    // No mostrar nunca el cuerpo remoto (ni scripts, trazas o tokens) al usuario.
    let detail: unknown = null
    if (res.headers.get("content-type")?.toLowerCase().includes("application/json")) {
      const data: unknown = await res.json().catch(() => null)
      if (data && typeof data === "object" && "detail" in data) {
        detail = (data as { detail: unknown }).detail
      }
    }
    const safeDetail =
      typeof detail === "string" &&
      detail.length <= 180 &&
      !/[<>]/.test(detail) &&
      !/token|authorization|api.key|traceback/i.test(detail)
        ? detail
        : null
    const statusMessage =
      res.status === 429
        ? "Servicio de rutas ocupado. Espere un momento antes de reintentar."
        : [502, 503, 504].includes(res.status)
          ? "No fue posible calcular la ruta: el servicio no respondió correctamente. Reintente."
          : res.status === 401 || res.status === 403
            ? "No se pudo autorizar el cálculo de rutas."
            : "No fue posible calcular la ruta ORS."
    if (res.status >= 500 || res.status === 429 || res.status === 408) {
      throw new OrsUnavailableError(safeDetail || statusMessage)
    }
    throw new Error(safeDetail || statusMessage)
  }
  const data: unknown = await res.json().catch(() => null)
  if (
    !data ||
    typeof data !== "object" ||
    !("routes" in data) ||
    !Array.isArray((data as { routes: unknown }).routes) ||
    (data as { routes: unknown[] }).routes.length === 0 ||
    !("totals" in data)
  ) {
    throw new OrsUnavailableError("El servicio devolvió una ruta incompleta.")
  }
  return data as DistribuidoraPlanificacionOrsResponse
}

export type DispatchPlanStatus =
  | "draft"
  | "planned"
  | "invoicing"
  | "ready_for_picking"
  | "picking_generated"
  | "closed"
  | "dispatched"
  | "delivered"
  | "squared"

export type DispatchPlanSummary = {
  id: number
  plan_session_id?: string | null
  planning_code?: string | null
  planning_name?: string | null
  planning_date: string
  truck_id?: number | null
  truck_name?: string | null
  route_name: string
  status: DispatchPlanStatus
  driver_count?: number
  assistant_count?: number
  /** true = assistant_count informado explícitamente (migración 054). */
  peonetas_recorded?: boolean | null
  driver_name?: string | null
  driver_user_id?: number | null
  km_total?: number | null
  duration_min?: number | null
  total_route_cost_clp?: number | null
  planning_origin?: string | null
  /** false = no interpretar km/costos 0 como métricas ORS reales */
  ors_metrics_calculated?: boolean | null
  weight_total_kg?: number | null
  weight_cobertura_pct?: number | null
  final_margin_clp?: number | null
  net_operational_clp?: number | null
  order_count?: number
  total_oc_amount?: number
  invoiced_confirmed?: number
  invoiced_probable?: number
  invoiced_pending?: number
  confirmed_at?: string | null
  created_at?: string
}

export type DispatchPlanDriverOption = {
  user_id: number
  email?: string | null
  nombre_usuario?: string | null
  display_name: string
}

export type DispatchPlanDriverInfo = {
  plan_id: number
  planning_date?: string
  status?: string
  planning_origin?: string | null
  /** Desde sesión simple_list vinculada; ausente en ORS histórico. */
  company_id?: number | null
  office_id?: number | null
  driver_user_id?: number | null
  driver_name?: string | null
  assistant_count?: number | null
  peonetas_recorded?: boolean | null
  peonetas_label?: string | null
  peonetas_unit_cost_clp?: number | null
  peonetas_cost_clp?: number | null
  peonetas_cost_source?: string | null
  peonetas_editable?: boolean
  driver_pending?: boolean
  driver?: (DispatchPlanDriverOption & { active?: boolean }) | null
  history?: {
    id: number
    created_at?: string
    actor_name?: string | null
    reason?: string | null
    previous_driver_user_id?: number | null
    previous_driver_name?: string | null
    new_driver_user_id?: number | null
    new_driver_name?: string | null
  }[]
  peonetas_history?: {
    id: number
    created_at?: string
    actor_name?: string | null
    reason?: string | null
    previous_assistant_count?: number | null
    new_assistant_count?: number | null
    peonetas_cost_clp?: number | null
    cost_delta_clp?: number | null
    margin_updated?: boolean | null
  }[]
}

export async function listDispatchPlansRecent(params?: {
  limit?: number
  signal?: AbortSignal
}): Promise<{ items: DispatchPlanSummary[] }> {
  const qs = new URLSearchParams()
  qs.set("limit", String(params?.limit ?? 50))
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/dispatch-plans?${qs}`,
    { headers: getAuthHeaders(), signal: params?.signal },
    DEFAULT_FETCH_TIMEOUT_MS,
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al listar planificaciones")
  }
  return res.json() as Promise<{ items: DispatchPlanSummary[] }>
}

export async function getDispatchPlanHeader(
  planId: number,
  signal?: AbortSignal,
): Promise<{ plan: DispatchPlanSummary }> {
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/header`,
    { headers: getAuthHeaders(), signal },
    DEFAULT_FETCH_TIMEOUT_MS,
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar cabecera del plan")
  }
  return res.json() as Promise<{ plan: DispatchPlanSummary }>
}

export type DispatchDriverDiagnostics = {
  requirements_summary_es?: string
  eligible_count?: number
  note_es?: string
  ineligible_near_misses?: {
    user_id: number
    display_name?: string
    missing?: string[]
    missing_labels?: string[]
  }[]
}

export async function listAvailableDispatchDrivers(params?: {
  company_id?: number
  office_id?: number
  diagnostics?: boolean
}): Promise<{
  items: DispatchPlanDriverOption[]
  diagnostics?: DispatchDriverDiagnostics
}> {
  const qs = new URLSearchParams()
  if (params?.company_id) qs.set("company_id", String(params.company_id))
  if (params?.office_id) qs.set("office_id", String(params.office_id))
  if (params?.diagnostics) qs.set("diagnostics", "1")
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/available-drivers${qs.toString() ? `?${qs}` : ""}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    if (res.status === 403) throw new Error("Tu usuario no tiene permiso para asignar choferes.")
    throw new Error("No se pudo cargar la lista de choferes.")
  }
  return res.json()
}

export async function getDispatchDriverEligibility(
  userId: number,
  params?: { company_id?: number; office_id?: number },
): Promise<{
  user_id: number
  eligible: boolean
  display_name?: string
  missing?: string[]
  missing_labels?: string[]
  requirements_summary_es?: string
  has_pwa?: boolean
  has_chofer_profile?: boolean
}> {
  const qs = new URLSearchParams()
  if (params?.company_id) qs.set("company_id", String(params.company_id))
  if (params?.office_id) qs.set("office_id", String(params.office_id))
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/driver-eligibility/${userId}${
      qs.toString() ? `?${qs}` : ""
    }`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al diagnosticar chofer")
  }
  return res.json()
}

export async function getDispatchPlanDriver(
  planId: number,
): Promise<DispatchPlanDriverInfo> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/driver`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar chofer del plan")
  }
  return res.json()
}

export async function assignDispatchPlanDriver(
  planId: number,
  body: {
    driver_user_id: number
    reason: string
    company_id?: number
    office_id?: number
  },
): Promise<{
  status: string
  plan_id: number
  driver_user_id: number
  driver_name?: string
  same_day_conflicts?: unknown[]
}> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/assign-driver`,
    {
      method: "POST",
      headers: getAuthHeaders(),
      body: JSON.stringify(body),
    },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al asignar chofer")
  }
  return res.json()
}

export async function updateDispatchPlanPeonetas(
  planId: number,
  body: { assistant_count: number; reason: string },
): Promise<{
  status: string
  plan_id: number
  assistant_count: number
  peonetas_recorded?: boolean
  peonetas_cost_clp?: number | null
  peonetas_unit_cost_clp?: number | null
  cost_delta_clp?: number | null
  margin_updated?: boolean
  cost_note_es?: string | null
}> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/peonetas`,
    {
      method: "POST",
      headers: getAuthHeaders(),
      body: JSON.stringify(body),
    },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al actualizar peonetas")
  }
  return res.json()
}

/** Planificación simplificada (lista/Excel) — backend es autoridad. */
export type SimplePlanningPreviewItem = {
  folio?: number | null
  input?: string
  status: string
  blocking?: boolean
  warnings?: string[]
  document_id?: number | null
  identity_fingerprint?: string | null
  /** Monto total de la OC vigente (Bsale/PostgreSQL). No es monto de factura. */
  total_amount?: number | null
  client?: {
    client_id?: number | null
    client_name?: string | null
    municipality?: string | null
    address?: string | null
    has_georef?: boolean
    lat?: number | null
    lng?: number | null
  } | null
  products?: {
    variant_id?: number | null
    description?: string | null
    code?: string | null
    quantity?: number | null
  }[]
  weight?: {
    peso_total_kg?: number | null
    known_weight_kg?: number | null
    coverage_percent?: number | null
    quality?: string | null
    missing_products?: number | null
    label?: string | null
    weight_total_determined?: boolean
    products_without_weight?: {
      variant_id?: number | null
      code?: string | null
      description?: string | null
    }[]
  }
  billing_status?: string | null
  billing_label?: string | null
  invoices?: unknown[]
  invoice_count?: number
  plans?: unknown[]
  conflicting_active_plans?: unknown[]
  audit_oc?: { suggested?: boolean; path?: string; hint?: string | null }
}

export type SimplePlanningAssignPreview = {
  wrote?: boolean
  planning_origin?: string
  planning_date?: string
  dispatch_name?: string | null
  blocking_count?: number
  request_duplicate_folios?: number[]
  fingerprint_drifts?: unknown[]
  active_plan_conflicts?: unknown[]
  trucks?: {
    truck_id: number
    truck?: { name?: string; max_weight_kg?: number | null; active?: boolean } | null
    truck_missing?: boolean
    order_count?: number
    capacity?: {
      assigned_weight_kg?: number
      known_weight_kg?: number
      estimated_weight_kg?: number
      unavailable_order_count?: number
      incomplete_order_count?: number
      unevaluable_order_count?: number
      requires_incomplete_weight_ack?: boolean
      requires_unevaluable_weight_ack?: boolean
      weight_total_determined?: boolean
      truck_max_weight_kg?: number | null
      utilization_pct?: number | null
      overloaded?: boolean
      capacity_known?: boolean
      warnings?: string[]
      blocking?: boolean
    }
    blocking?: boolean
    warnings?: string[]
    orders?: SimplePlanningPreviewItem[]
    picking_preview?: {
      kind?: string
      not_final_invoiced_picking?: boolean
      products_consolidated?: {
        description?: string | null
        code?: string | null
        quantity?: number
        oc_folios?: number[]
      }[]
      clients?: { folio?: number; client?: unknown; product_lines?: number }[]
    }
  }[]
  assignments?: {
    folio: number
    truck_id: number
    status?: string
    blocking?: boolean
    warnings?: string[]
    identity_fingerprint?: string | null
  }[]
}

export class SimplePlanningApiError extends Error {
  code?: string
  drifts?: unknown[]
  sessionObsolete?: boolean
  folios?: number[]

  constructor(
    message: string,
    opts?: {
      code?: string
      drifts?: unknown[]
      sessionObsolete?: boolean
      folios?: number[]
    },
  ) {
    super(message)
    this.name = "SimplePlanningApiError"
    this.code = opts?.code
    this.drifts = opts?.drifts
    this.sessionObsolete = opts?.sessionObsolete
    this.folios = opts?.folios
  }
}

async function _simplePlanningError(res: Response, fallback: string): Promise<never> {
  const text = await res.text().catch(() => "")
  try {
    const j = JSON.parse(text) as { detail?: unknown }
    const d = j.detail
    if (typeof d === "string") throw new SimplePlanningApiError(d)
    if (d && typeof d === "object" && "message" in (d as object)) {
      const obj = d as {
        message: string
        code?: string
        drifts?: unknown[]
        session_obsolete?: boolean
        folios?: number[]
      }
      throw new SimplePlanningApiError(String(obj.message), {
        code: obj.code,
        drifts: obj.drifts,
        sessionObsolete: Boolean(obj.session_obsolete),
        folios: obj.folios,
      })
    }
  } catch (e) {
    if (e instanceof Error && e.message && e.message !== text) throw e
  }
  throw new SimplePlanningApiError(text || fallback)
}

export async function postSimplePlanningPreview(body: {
  company_id?: number
  office_id?: number
  folios: (string | number)[]
}): Promise<{
  wrote: boolean
  items: SimplePlanningPreviewItem[]
  blocking_count?: number
  unique_folios?: number
  counts?: Record<string, number>
}> {
  const res = await fetch(`${API_URL}/distribuidora/simple-planning/preview`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) await _simplePlanningError(res, "Error al previsualizar OC")
  return res.json()
}

export async function postSimplePlanningAssignPreview(body: {
  company_id?: number
  office_id?: number
  planning_date?: string | null
  dispatch_name?: string | null
  assignments: {
    folio: string | number
    truck_id: number
    driver_name?: string | null
    expected_fingerprint?: string | null
  }[]
}): Promise<SimplePlanningAssignPreview> {
  const res = await fetch(`${API_URL}/distribuidora/simple-planning/assign-preview`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) await _simplePlanningError(res, "Error al previsualizar asignación")
  return res.json()
}

export type SimplePlanningOrsSnapshot = {
  route_fingerprint: string
  truck_id: number
  document_ids: number[]
  all_document_ids?: number[]
  route_coverage?: "full" | "partial" | "none" | string | null
  clients_total?: number | null
  clients_georef?: number | null
  clients_pending?: number | null
  km_scope?: string | null
  distance_km?: number | null
  duration_min?: number | null
  liters_estimated?: number | null
  diesel_price_per_liter?: number | null
  fuel_cost_clp?: number
  crew_cost_clp?: number
  ferry_cost_clp?: number
  toll_cost_clp?: number
  extras_cost_clp?: number
  total_route_cost_clp?: number
  route_geometry?: {
    type?: string
    coordinates?: [number, number][]
    quillotana_route_meta?: Record<string, unknown>
  } | null
  preserve_order?: boolean
  calculated_at?: string
  depot?: { lat: number; lng: number } | null
  stop_coords?: { document_id: number; lat: number; lng: number }[]
  pending_clients?: {
    client_id?: number | null
    client_name?: string | null
    address?: string | null
    municipality?: string | null
    oc_document_ids?: number[]
    folios?: (number | null)[]
    missing_georef_reason?: string | null
  }[]
}

export type SimplePlanningCalculateRouteResult = {
  ok: boolean
  ors_metrics_calculated: boolean
  preserve_order?: boolean
  truck_id: number
  route_fingerprint?: string
  route_coverage?: "full" | "partial" | "none" | string | null
  clients_total?: number | null
  clients_georef?: number | null
  clients_pending?: number | null
  km_scope?: string | null
  stops_georef_count?: number
  stops_pending_count?: number
  stops_pending_georef?: {
    document_id?: number
    client_id?: number | null
    folio?: number | null
    client_name?: string | null
    address?: string | null
    municipality?: string | null
    oc_document_ids?: number[]
    folios?: (number | null)[]
    missing_georef_reason?: string | null
  }[]
  stops?: {
    document_id: number
    folio?: number | null
    client_id?: number | null
    client_name?: string | null
    address?: string | null
    municipality?: string | null
    lat: number
    lng: number
    oc_document_ids?: number[]
    folios?: (number | null)[]
  }[]
  depot?: { lat: number; lng: number } | null
  distance_km?: number | null
  duration_min?: number | null
  geometry?: {
    type?: string
    coordinates?: [number, number][]
    quillotana_route_meta?: Record<string, unknown>
  } | null
  liters_estimated?: number | null
  fuel_cost_clp?: number | null
  crew_cost_clp?: number | null
  total_route_cost_clp?: number | null
  message?: string | null
  ors_snapshot?: SimplePlanningOrsSnapshot | null
}

export async function postSimplePlanningCalculateRoute(body: {
  company_id?: number
  office_id?: number
  truck_id: number
  document_ids: number[]
  camion?: string | null
}): Promise<SimplePlanningCalculateRouteResult> {
  const res = await fetch(`${API_URL}/distribuidora/simple-planning/calculate-route`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) await _simplePlanningError(res, "Error al calcular ruta ORS")
  return res.json()
}

export async function postSimplePlanningPrepareConfirm(body: {
  company_id?: number
  office_id?: number
  planning_date?: string | null
  truck_id: number
  dispatch_name?: string | null
  driver_name?: string | null
  driver_user_id: number
  /** Cant. peonetas del camión (0..10). Requerido. */
  assistant_count: number
  idempotency_key?: string | null
  acknowledge_incomplete_weight?: boolean
  acknowledge_unevaluable_weight?: boolean
  ors_snapshot?: SimplePlanningOrsSnapshot | null
  assignments: {
    folio: string | number
    truck_id: number
    driver_name?: string | null
    expected_fingerprint?: string | null
  }[]
}): Promise<{
  status: string
  idempotent?: boolean
  session?: { session_id: string; plan_session_id?: string; truck_id?: number }
  confirmed_plan_id?: number
  capacity?: {
    known_weight_kg?: number
    incomplete_order_count?: number
    unevaluable_order_count?: number
    requires_incomplete_weight_ack?: boolean
    requires_unevaluable_weight_ack?: boolean
  }
  weight_acknowledgement?: {
    incomplete_weight?: boolean
    unevaluable_weight?: boolean
    does_not_authorize_route_departure?: boolean
  }
}> {
  const res = await fetch(`${API_URL}/distribuidora/simple-planning/prepare-confirm`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) await _simplePlanningError(res, "Error al preparar confirmación")
  return res.json()
}

export async function postSimplePlanningConfirm(body: {
  session_id: string
}): Promise<{
  status: string
  wrote?: boolean
  idempotent?: boolean
  plan_id?: number
  planning_origin?: string
  ors_metrics_calculated?: boolean
  result?: { plan?: { id?: number; planning_code?: string; status?: string } }
}> {
  const res = await fetch(`${API_URL}/distribuidora/simple-planning/confirm`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) await _simplePlanningError(res, "Error al confirmar planificación")
  return res.json()
}

export type DispatchPlanLoadSummary = {
  header: {
    planning_code: string
    planning_date: string
    planning_name: string
    truck_name: string
    driver_name?: string
    driver_label?: string
    assistant_label?: string
    assistant_names?: string[]
    assistant_count?: number
    peonetas_recorded?: boolean
    route_name: string
    communes?: string
    sello?: string
  }
  kpis: {
    clients: number
    documents: number
    clients_from_oc?: number
    clients_from_picking?: number | null
    documents_from_invoices?: number
    documents_from_picking?: number | null
    oc_count?: number
    /** Venta OC total del plan (todas las órdenes). */
    oc_total_amount_clp?: number
    /** Venta facturada/confirmada (related + auto). */
    confirmed_sales_clp?: number
    /** Venta en picking generado (documentos incluidos). */
    picking_sales_clp?: number
    /** Compat: prioriza picking → confirmada → OC. */
    sales_total_clp: number
    distinct_products: number
    total_units: number
    estimated_boxes: number
  }
  invoicing: {
    confirmed_manual: number
    confirmed_auto: number
    confirmed_total: number
    probable: number
    pending: number
    oc_total_amount_clp?: number
    confirmed_amount_clp: number
    probable_amount_clp: number
    pending_amount_clp: number
  }
  costs: {
    fuel_clp: number | null
    crew_clp: number | null
    tolls_clp: number | null
    ferry_clp: number | null
    extras_clp: number | null
    route_total_clp: number | null
    km_total?: number | null
    duration_min?: number | null
    liters_estimated?: number | null
    ors_metrics_calculated?: boolean
    route_coverage?: "full" | "partial" | "none" | string | null
    clients_total?: number | null
    clients_georef?: number | null
    clients_pending?: number | null
    km_scope?: string | null
    note?: string | null
  }
  ors_metrics_calculated?: boolean
  results: {
    commercial_margin_clp?: number | null
    net_operational_clp?: number | null
    margin_visible: boolean
    margin_message?: string | null
  }
  picking: {
    has_snapshot: boolean
    version?: number | null
    picking_id?: number | null
    generated_at?: string | null
    ready_to_generate: boolean
    ready_reason?: string | null
  }
  operational_status: string
  operational_status_label: string
  weight?: {
    frozen: boolean
    truck_max_weight_kg?: number | null
    weight_total_kg: number
    utilization_pct?: number | null
    orders_count: number
    productos_totales: number
    unidades_totales: number
    cobertura_pct: number
    calculated_at?: string | null
    calc_version?: string | null
  }
}

export type DispatchPlanDashboard = {
  plan: DispatchPlanSummary
  load_summary?: DispatchPlanLoadSummary
  invoicing: {
    total_orders: number
    total_oc_amount_clp: number
    amounts_basis?: string
    amounts_basis_label_es?: string
    confirmed: {
      count: number
      amount_clp: number
      auto_confirmed_count?: number
      amount_source?: string
    }
    probable: { count: number; amount_clp: number; amount_source?: string }
    pending: { count: number; amount_clp: number; amount_source?: string }
  }
  invoiced_items: DispatchPlanInvoicedRow[]
  warnings: {
    oc_document_id: number | null
    oc_number?: number | null
    scope?: "global" | string
    message: string
  }[]
  probable_notes: {
    oc_document_id: number | null
    oc_number?: number | null
    probable_document_number?: number | null
    probable_score?: number | null
    message: string
  }[]
  margin: {
    visible: boolean
    restricted?: boolean
    unavailable?: boolean
    partial?: boolean
    live?: boolean
    message?: string
    oc_sales_clp?: number | null
    commercial_margin_clp?: number | null
    commercial_margin_pct?: number | null
    invoiced_revenue_clp?: number
    invoiced_cost_clp?: number | null
    route_cost_clp?: number | null
    net_operational_clp?: number | null
    ors_metrics_calculated?: boolean | null
    route_coverage?: "full" | "partial" | "none" | string | null
    source?: string
    cost_basis?: string | null
    cost_coverage?: {
      lines_with_cost?: number | null
      lines_total?: number | null
    } | null
    calculated_at?: string | null
    historical_commercial_margin_clp?: number | null
  } | null
  picking: {
    client_endpoint: string
    product_endpoint: string
    ready: boolean
    reason?: string | null
  }
  cuadratura?: {
    started: boolean
    status?: string | null
    label?: string | null
    closed_at?: string | null
  }
  invoicing_source?: string
  /** true si el backend degradó la respuesta por error interno */
  degraded?: boolean
  plan_orders?: DispatchPlanOrderWeightRow[]
}

export type DispatchPlanOrderWeightRow = {
  oc_document_id: number
  oc_number?: number | null
  client_name?: string | null
  oc_total_amount?: number | null
  peso_total_kg?: number | null
  weight_kg?: number | null
  cobertura_logistica?: number | null
  porcentaje_cobertura_peso?: number | null
  route_order?: number
  weight_frozen?: boolean
}

/** Dashboard liviano (sin pickings; margen opcional). */
export const DASHBOARD_FETCH_TIMEOUT_MS = 120_000

export async function getDispatchPlanDashboard(
  planId: number,
  signal?: AbortSignal,
  opts?: { include_margin?: boolean },
): Promise<DispatchPlanDashboard> {
  const qs = new URLSearchParams()
  if (opts?.include_margin) qs.set("include_margin", "true")
  const q = qs.toString()
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/dashboard${q ? `?${q}` : ""}`,
    { headers: getAuthHeaders(), signal },
    DASHBOARD_FETCH_TIMEOUT_MS,
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar dashboard del plan")
  }
  return res.json() as Promise<DispatchPlanDashboard>
}

export async function repairDispatchPlanSnapshot(planId: number): Promise<unknown> {
  const res = await fetch(`${API_URL}/distribuidora/dispatch-plans/${planId}/repair-snapshot`, {
    method: "POST",
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al reparar snapshot")
  }
  return res.json()
}

/** Recalcula margen comercial vivo y persiste indicadores (acción explícita). */
export async function refreshDispatchPlanCommercialMargin(
  planId: number,
): Promise<Record<string, unknown>> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/refresh-commercial-margin`,
    {
      method: "POST",
      headers: getAuthHeaders(),
    },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al actualizar datos comerciales")
  }
  return res.json() as Promise<Record<string, unknown>>
}

export type DispatchPlanInvoicedRow = {
  oc_document_id: number
  oc_number?: number | null
  route_order?: number
  status: "confirmed" | "probable" | "missing"
  relation_source?: string | null
  is_invoiced_confirmed?: boolean | null
  is_auto_confirmed?: boolean | null
  related_document_id?: number | null
  related_document_number?: number | null
  related_document_type_label?: string | null
  probable_document_number?: number | null
  probable_score?: number | null
  document_total?: number | null
  billing_status?: string | null
  fulfillment_status?: string | null
  excluded_reason?: string | null
}

export type DispatchPlanExcludePreview = {
  plan_id: number
  planning_code?: string | null
  plan_status?: string | null
  oc_document_id: number
  oc_number?: number | null
  oc_total_amount?: number | null
  client_name?: string | null
  already_excluded?: boolean
  can_exclude?: boolean
  blockers?: Array<{ code?: string; message?: string }>
  requires_reason?: boolean
  note_es?: string
}

export async function previewDispatchPlanOrderExclude(
  planId: number,
  ocDocumentId: number,
): Promise<DispatchPlanExcludePreview> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/orders/${ocDocumentId}/exclude-preview`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo evaluar la exclusión")
  }
  return res.json()
}

export async function excludeDispatchPlanOrder(
  planId: number,
  ocDocumentId: number,
  reason: string,
): Promise<Record<string, unknown>> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/orders/${ocDocumentId}/exclude`,
    {
      method: "POST",
      headers: getAuthHeaders(),
      body: JSON.stringify({ reason }),
    },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo excluir la OC")
  }
  return res.json()
}

export async function getDispatchPlanOrderExclusions(
  planId: number,
): Promise<{
  plan_id: number
  excluded_orders: Array<Record<string, unknown>>
  events: Array<Record<string, unknown>>
  count: number
}> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/orders/exclusions`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo cargar exclusiones")
  }
  return res.json()
}

export async function getDispatchPlansBySession(
  planSessionId: string,
  signal?: AbortSignal,
): Promise<{
  items: DispatchPlanSummary[]
}> {
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/dispatch-plans/by-session/${encodeURIComponent(planSessionId)}`,
    { headers: getAuthHeaders(), signal },
    DEFAULT_FETCH_TIMEOUT_MS,
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar planes de despacho")
  }
  return res.json() as Promise<{ items: DispatchPlanSummary[] }>
}

export async function confirmDispatchPlan(body: {
  plan_session_id: string
  truck_id: number
  route_name: string
  planning_name?: string | null
  driver_user_id: number
  planning_date: string
  driver_count: number
  assistant_count: number
  driver_cost_clp: number
  assistant_cost_clp: number
  diesel_price_per_liter: number
  ors_metrics_calculated?: boolean
  km_total: number | null
  duration_min: number | null
  liters_estimated: number | null
  fuel_cost_clp: number
  ferry_cost_clp: number
  toll_cost_clp: number
  extras_cost_clp: number
  crew_cost_clp: number
  total_route_cost_clp: number
  route_geometry?: Record<string, unknown> | null
  orders: {
    oc_document_id: number
    oc_number?: number | null
    route_order: number
    client_id?: number | null
    client_name?: string | null
    address?: string | null
    city?: string | null
    seller_name?: string | null
    oc_total_amount?: number | null
    lat?: number | null
    lng?: number | null
  }[]
}): Promise<{
  plan: DispatchPlanSummary
  orders: unknown[]
  same_day_conflicts?: { id: number; status: string }[]
  picking_warning?: string | null
}> {
  const res = await fetch(`${API_URL}/distribuidora/dispatch-plans/confirm`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const data = await res.json().catch(() => null)
    const detail = data?.detail?.message ?? _detailFromBody(data)
    throw new Error(detail || "No se pudo confirmar. Revisa el estado del camión en Planificaciones.")
  }
  return res.json()
}

export async function getDispatchPlanInvoicedDocuments(planId: number): Promise<{
  dispatch_plan_id: number
  items: DispatchPlanInvoicedRow[]
  summary: {
    confirmed: number
    auto_confirmed?: number
    probable: number
    missing: number
    total: number
  }
  warnings: { oc_document_id: number; oc_number?: number | null; message: string }[]
  probable_notes: {
    oc_document_id: number
    message: string
    probable_document_number?: number | null
    probable_score?: number | null
  }[]
  ready_for_picking: boolean
}> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/invoiced-documents`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al revisar facturación")
  }
  return res.json() as Promise<{
    dispatch_plan_id: number
    items: DispatchPlanInvoicedRow[]
    summary: {
      confirmed: number
      auto_confirmed?: number
      probable: number
      missing: number
      total: number
    }
    warnings: { oc_document_id: number; oc_number?: number | null; message: string }[]
    probable_notes: {
      oc_document_id: number
      message: string
      probable_document_number?: number | null
      probable_score?: number | null
    }[]
    ready_for_picking: boolean
  }>
}

export async function downloadDispatchPlanBillingExcel(planId: number): Promise<void> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/billing-export`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al descargar Excel de facturación")
  }
  const blob = await res.blob()
  const cd = res.headers.get("Content-Disposition")
  const m = cd?.match(/filename="([^"]+)"/)
  const name = m?.[1] ?? `facturacion_plan_${planId}.xlsx`
  const url = URL.createObjectURL(blob)
  const a = document.createElement("a")
  a.href = url
  a.download = name
  a.click()
  URL.revokeObjectURL(url)
}

export type DispatchPlanPickingHeader = {
  plan_id: number
  planning_number: string
  planning_name?: string
  delivery_date: string
  route_name: string
  communes: string
  truck_name: string
  driver_name?: string
  driver_label: string
  assistant_label: string
  assistant_names?: string[]
  assistant_count?: number
  peonetas_recorded?: boolean
  sello: string
  load_kpis?: {
    clients: number
    documents: number
    sales_total_clp: number
    distinct_products: number
    total_units: number
    estimated_boxes: number
  }
  peso_total_picking_kg?: number | null
  load_batch?: {
    id: number
    name: string
    description?: string | null
  }
}

export type DispatchPlanPickingClientRow = {
  route_order?: number | null
  client_id?: number | null
  city?: string
  client_name?: string
  fantasy_name?: string
  address?: string
  phone?: string
  document_number?: number | null
  document_type?: string
  payment_method?: string
  seller_name?: string
  seller_phone?: string
  observations?: string
  delivery_notes?: string
  document_total?: number | null
  related_document_id?: number
  relation_source?: string | null
  inclusion?: string
  is_probable_included?: boolean
  probable_score?: number | null
  peso_total_kg?: number | null
  weight_kg?: number | null
  cantidad_unidades?: number | null
  cantidad_cajas?: number | null
}

export type DispatchPlanPickingProductRow = {
  sucursal_bodega?: string
  unidades?: number | null
  tipo_producto?: string
  producto?: string
  variante?: string
  product_name?: string
  variant_name?: string
  display_name?: string
  producto_variante?: string
  codigo_barras?: string | null
  cajas?: number | null
  cajas_efectivas?: number | null
  units_per_box?: number | null
  units_per_box_efectivo?: number | null
  sin_unidad_caja?: boolean
  total_monto?: number | null
}

export type DispatchPlanPickingClientResponse = {
  dispatch_plan_id: number
  picking_id?: number
  version?: number
  is_current?: boolean
  generated_at?: string
  source?: string
  ready?: boolean
  reason?: string | null
  header?: DispatchPlanPickingHeader
  clients: DispatchPlanPickingClientRow[]
  warnings?: string[]
  include_probable?: boolean
  totals?: { stops: number; document_total_clp: number }
  degraded?: boolean
}

export type DispatchPlanPickingProductResponse = {
  dispatch_plan_id: number
  picking_id?: number
  version?: number
  is_current?: boolean
  generated_at?: string
  source?: string
  ready?: boolean
  reason?: string | null
  header?: DispatchPlanPickingHeader
  items: DispatchPlanPickingProductRow[]
  warnings?: string[]
  include_probable?: boolean
  totals?: {
    lines: number
    unidades: number
    cajas: number
    total_monto_clp: number
  }
  degraded?: boolean
  load_batch_id?: number | null
  load_batch_name?: string | null
  document_assignment_complete?: boolean
  documents_unassigned?: number
  documents_total?: number
}

export const DISPATCH_PLAN_PICKING_WAIT_MESSAGE =
  "Los pickings estarán disponibles una vez existan documentos facturados o relacionados."

export const DISPATCH_PLAN_PICKING_NO_CONFIRMED_MESSAGE =
  "No hay documentos facturados confirmados para este plan."

// Al persistir una versión se reciben ambos listados y sus totales en el mismo objeto.
type DispatchPlanPickingBundle = DispatchPlanPickingClientResponse & DispatchPlanPickingProductResponse

export type DispatchPlanPickingGenerateResponse =
  | (DispatchPlanPickingBundle & { ready: true })
  | (Partial<DispatchPlanPickingBundle> & { dispatch_plan_id: number; ready: false; reason: string })

export async function generateDispatchPlanPicking(
  planId: number,
  opts?: { validate?: boolean; includeProbable?: boolean; reason?: string },
): Promise<DispatchPlanPickingGenerateResponse> {
  const qs = new URLSearchParams()
  qs.set("validate", opts?.validate === false ? "false" : "true")
  if (opts?.includeProbable) qs.set("include_probable", "true")
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/picking/generate?${qs}`,
    {
      method: "POST",
      headers: getAuthHeaders(),
      body: JSON.stringify(opts?.reason ? { reason: opts.reason } : {}),
    },
    DASHBOARD_FETCH_TIMEOUT_MS,
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al generar picking")
  }
  return res.json() as Promise<DispatchPlanPickingGenerateResponse>
}

export async function listDispatchPlanPickings(
  planId: number,
): Promise<{
  dispatch_plan_id: number
  items: {
    picking_id: number
    version: number
    is_current?: boolean
    generated_at?: string
  }[]
}> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/pickings`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al listar versiones de picking")
  }
  return res.json() as Promise<{
    dispatch_plan_id: number
    items: { picking_id: number; version: number; is_current?: boolean }[]
  }>
}

async function downloadDispatchPlanPickingExport(
  planId: number,
  kind: "cliente" | "producto",
  opts?: { version?: number; pickingId?: number; loadBatchId?: number },
): Promise<void> {
  const qs = new URLSearchParams()
  if (opts?.version != null) qs.set("version", String(opts.version))
  if (opts?.pickingId != null) qs.set("picking_id", String(opts.pickingId))
  if (opts?.loadBatchId != null) qs.set("load_batch_id", String(opts.loadBatchId))
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/picking-${kind}/export?${qs}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al descargar Excel de picking")
  }
  const blob = await res.blob()
  const cd = res.headers.get("Content-Disposition")
  const m = cd?.match(/filename="([^"]+)"/)
  const name = m?.[1] ?? `picking_${kind}_${planId}.xlsx`
  const url = URL.createObjectURL(blob)
  const a = document.createElement("a")
  a.href = url
  a.download = name
  a.click()
  URL.revokeObjectURL(url)
}

export async function downloadDispatchPlanPickingClienteExcel(
  planId: number,
  opts?: { version?: number; pickingId?: number; loadBatchId?: number },
): Promise<void> {
  return downloadDispatchPlanPickingExport(planId, "cliente", opts)
}

export async function downloadDispatchPlanPickingProductoExcel(
  planId: number,
  opts?: { version?: number; pickingId?: number; loadBatchId?: number },
): Promise<void> {
  return downloadDispatchPlanPickingExport(planId, "producto", opts)
}

export type DocumentLoadReconciliationResponse = {
  dispatch_plan_id: number
  has_picking?: boolean
  picking_version?: number | null
  documents_total?: number
  documents_unassigned?: number
  document_assignment_complete?: boolean
  reconciled?: number
  already_assigned?: number
  pending?: number
  organization_ready?: boolean
  conflicts?: {
    related_document_id: number
    code?: string
    message_es?: string
    load_batch_ids?: number[]
    oc_document_ids?: number[]
    oc_document_id?: number
    current_load_batch_id?: number
    suggested_load_batch_id?: number
  }[]
  groups?: {
    load_batch_id: number
    name?: string | null
    sort_order?: number | null
    documents_assigned: number
    picking_export_ready: boolean
  }[]
}

export async function postDispatchPlanDocumentLoadReconciliation(
  planId: number,
  opts?: { overwriteManual?: boolean },
): Promise<DocumentLoadReconciliationResponse> {
  const qs = new URLSearchParams()
  if (opts?.overwriteManual) qs.set("overwrite_manual", "true")
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/document-load-reconciliation?${qs}`,
    { method: "POST", headers: getAuthHeaders() },
  )
  if (!res.ok) {
    throw new Error(await res.text().catch(() => "Error al conciliar documentos por grupo"))
  }
  return res.json()
}

export type DocumentLoadReassignmentMove = {
  related_document_id: number
  oc_document_id: number
  from_load_batch_id?: number | null
  to_load_batch_id: number
  from_load_batch_name?: string | null
  to_load_batch_name?: string | null
  document_number?: number | null
  client_name?: string | null
}

export type DocumentLoadReassignmentPreview = {
  dispatch_plan_id: number
  plan_status?: string
  blocked?: boolean
  blocked_reason_es?: string | null
  can_apply?: boolean
  has_picking?: boolean
  picking_version?: number | null
  moves: DocumentLoadReassignmentMove[]
  hard_conflicts?: DocumentLoadReconciliationResponse["conflicts"]
  warnings_es?: string[]
  effects_es?: string[]
  scope_oc_document_ids?: number[]
  scope_related_document_ids?: number[]
  message_es?: string
  applied?: boolean
  reconciled?: number
  idempotent?: boolean
  audit?: Record<string, unknown>
}

export async function previewDocumentLoadReassignment(
  planId: number,
  body: { oc_document_ids?: number[]; related_document_ids?: number[] },
): Promise<DocumentLoadReassignmentPreview> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/document-load-reassignment/preview`,
    {
      method: "POST",
      headers: { ...getAuthHeaders(), "Content-Type": "application/json" },
      body: JSON.stringify({
        oc_document_ids: body.oc_document_ids || [],
        related_document_ids: body.related_document_ids || [],
      }),
    },
  )
  if (!res.ok) {
    throw new Error(await res.text().catch(() => "Error al previsualizar traslado documental"))
  }
  return res.json()
}

export async function applyDocumentLoadReassignment(
  planId: number,
  body: {
    oc_document_ids?: number[]
    related_document_ids?: number[]
    confirm: boolean
  },
): Promise<DocumentLoadReassignmentPreview> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/document-load-reassignment/apply`,
    {
      method: "POST",
      headers: { ...getAuthHeaders(), "Content-Type": "application/json" },
      body: JSON.stringify({
        oc_document_ids: body.oc_document_ids || [],
        related_document_ids: body.related_document_ids || [],
        confirm: Boolean(body.confirm),
      }),
    },
  )
  if (!res.ok) {
    throw new Error(await res.text().catch(() => "Error al aplicar traslado documental"))
  }
  return res.json()
}

export async function getDispatchPlanPickingCliente(
  planId: number,
  opts?: {
    validate?: boolean
    includeProbable?: boolean
    version?: number
    pickingId?: number
    loadBatchId?: number
    signal?: AbortSignal
  },
): Promise<DispatchPlanPickingClientResponse> {
  const qs = new URLSearchParams()
  if (opts?.validate === true) qs.set("validate", "true")
  if (opts?.includeProbable) qs.set("include_probable", "true")
  if (opts?.version != null) qs.set("version", String(opts.version))
  if (opts?.pickingId != null) qs.set("picking_id", String(opts.pickingId))
  if (opts?.loadBatchId != null) qs.set("load_batch_id", String(opts.loadBatchId))
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/picking-cliente?${qs}`,
    { headers: getAuthHeaders(), signal: opts?.signal },
    DASHBOARD_FETCH_TIMEOUT_MS,
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar picking por cliente")
  }
  const data = (await res.json()) as DispatchPlanPickingClientResponse
  if (data.ready === false && data.reason) {
    return data
  }
  return data
}

export async function getDispatchPlanPickingProducto(
  planId: number,
  opts?: {
    validate?: boolean
    includeProbable?: boolean
    version?: number
    pickingId?: number
    loadBatchId?: number
    signal?: AbortSignal
  },
): Promise<DispatchPlanPickingProductResponse> {
  const qs = new URLSearchParams()
  if (opts?.validate === true) qs.set("validate", "true")
  if (opts?.includeProbable) qs.set("include_probable", "true")
  if (opts?.version != null) qs.set("version", String(opts.version))
  if (opts?.pickingId != null) qs.set("picking_id", String(opts.pickingId))
  if (opts?.loadBatchId != null) qs.set("load_batch_id", String(opts.loadBatchId))
  const res = await fetchWithTimeout(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/picking-producto?${qs}`,
    { headers: getAuthHeaders(), signal: opts?.signal },
    DASHBOARD_FETCH_TIMEOUT_MS,
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar picking por producto")
  }
  const data = (await res.json()) as DispatchPlanPickingProductResponse
  if (data.ready === false && data.reason) {
    return data
  }
  return data
}

/** @deprecated Usar getDispatchPlanPickingCliente */
export async function getDispatchPlanPickingByClient(planId: number): Promise<{
  dispatch_plan_id: number
  clients: unknown[]
}> {
  return getDispatchPlanPickingCliente(planId)
}

/** @deprecated Usar getDispatchPlanPickingProducto */
export async function getDispatchPlanPickingByProduct(planId: number): Promise<{
  dispatch_plan_id: number
  items: unknown[]
}> {
  return getDispatchPlanPickingProducto(planId)
}

export type DispatchPlanLoadBatch = {
  id: number
  dispatch_plan_id: number
  sort_order: number
  name: string
  description?: string | null
  presentation_role?: "priority" | "consolidated" | "supplemental" | null
  is_reserved_supplemental?: boolean
  display_description?: string | null
  created_at?: string
  updated_at?: string
}

export type LoadOrganizationClientRow = {
  client_id?: number | null
  client_name: string
  oc_count: number
  folios: number[]
  oc_document_ids: number[]
  venta_oc_clp: number
  sku_distinct: number
  units: number
  cajas_equivalentes?: number | null
  cajas_partial?: boolean
  peso_conocido_kg: number
  peso_coverage_percent?: number | null
  load_batch_id?: number | null
  load_batch_name?: string | null
  limitations?: string[]
}

export type LoadOrganizationGroupSummary = {
  load_batch_id: number
  name?: string | null
  description?: string | null
  sort_order?: number | null
  presentation_role?: "priority" | "consolidated" | "supplemental" | null
  priority_review_warning?: boolean
  client_count: number
  clients: {
    client_id?: number | null
    client_name?: string | null
    oc_count?: number
    venta_oc_clp?: number
    sku_distinct?: number
  }[]
  oc_count: number
  venta_oc_clp: number
  sku_distinct: number
  units: number
  cajas_equivalentes?: number | null
  peso_conocido_kg: number
  peso_coverage_incomplete?: boolean
}

export type DispatchPlanLoadOrganizationResponse = {
  dispatch_plan_id: number
  schema_ready: boolean
  load_organization_status: "legacy" | "draft" | "organized" | string
  load_organization_version: number
  load_organization_updated_at?: string | null
  batches: DispatchPlanLoadBatch[]
  orders: {
    oc_document_id: number
    oc_number?: number | null
    client_id?: number | null
    client_name?: string | null
    oc_total_amount?: number | null
    load_batch_id?: number | null
  }[]
  clients: LoadOrganizationClientRow[]
  group_summaries: LoadOrganizationGroupSummary[]
  assignments: {
    oc_document_id: number
    load_batch_id: number
    client_id?: number | null
  }[]
  completeness: {
    total_orders: number
    assigned_orders: number
    unassigned_orders: number
    is_complete: boolean
    missing?: unknown[]
  }
  message?: string
  guidance?: {
    manual_only?: boolean
    priority_max_clients_suggested?: number
    note_es?: string
  }
}

export async function getDispatchPlanLoadOrganization(
  planId: number,
): Promise<DispatchPlanLoadOrganizationResponse> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/load-organization`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    throw new Error(await res.text().catch(() => "Error al cargar organización de carga"))
  }
  return res.json()
}

export async function saveDispatchPlanLoadOrganization(
  planId: number,
  body: {
    assignments: { oc_document_id: number; load_batch_id: number }[]
    organization_version: number
    mark_organized?: boolean
    allow_split_client?: boolean
  },
): Promise<DispatchPlanLoadOrganizationResponse> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/load-organization`,
    {
      method: "PUT",
      headers: getAuthHeaders(),
      body: JSON.stringify(body),
    },
  )
  if (res.status === 409) {
    const detail = await res.text().catch(() => "Conflicto de versión")
    throw new Error(detail || "Conflicto de concurrencia: recargue e intente de nuevo")
  }
  if (!res.ok) {
    throw new Error(await res.text().catch(() => "Error al guardar organización de carga"))
  }
  return res.json()
}

export type DispatchPlanDocumentAssignment = {
  id: number
  dispatch_plan_id: number
  load_batch_id: number | null
  related_document_id: number
  oc_document_id?: number | null
  document_number?: number | null
  client_name?: string | null
  document_total?: number | null
  assigned_at?: string
  load_batch_name?: string | null
  load_batch_sort_order?: number | null
}

export type DispatchPlanPickingAssignmentsResponse = {
  dispatch_plan_id: number
  batches: DispatchPlanLoadBatch[]
  assignments: DispatchPlanDocumentAssignment[]
  has_picking: boolean
  picking_version?: number | null
  picking_id?: number | null
  document_reconciliation?: DocumentLoadReconciliationResponse
}

export type DispatchPlanOrderSearchHit = {
  oc_document_id: number
  oc_number?: number | null
  client_id?: number | null
  client_name?: string | null
  oc_total_amount?: number | null
}

export type DispatchPlanOrderEvent = {
  id: number
  dispatch_plan_id: number
  action: string
  user_name?: string | null
  reason?: string | null
  oc_document_id?: number | null
  oc_number?: number | null
  picking_id?: number | null
  picking_version?: number | null
  created_at?: string
}

export async function getDispatchPlanLoadBatches(
  planId: number,
): Promise<{ dispatch_plan_id: number; items: DispatchPlanLoadBatch[] }> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/load-batches`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al cargar pickings"))
  return res.json()
}

export async function createDispatchPlanLoadBatch(
  planId: number,
  body: { name: string; description?: string },
): Promise<DispatchPlanLoadBatch> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/load-batches`,
    {
      method: "POST",
      headers: getAuthHeaders(),
      body: JSON.stringify(body),
    },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al crear picking"))
  return res.json()
}

export async function updateDispatchPlanLoadBatch(
  planId: number,
  batchId: number,
  body: { name: string; description?: string; sort_order?: number },
): Promise<DispatchPlanLoadBatch> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/load-batches/${batchId}`,
    {
      method: "PUT",
      headers: getAuthHeaders(),
      body: JSON.stringify(body),
    },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al actualizar picking"))
  return res.json()
}

export async function deleteDispatchPlanLoadBatch(
  planId: number,
  batchId: number,
): Promise<void> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/load-batches/${batchId}`,
    { method: "DELETE", headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al eliminar picking"))
}

export async function getDispatchPlanPickingAssignments(
  planId: number,
): Promise<DispatchPlanPickingAssignmentsResponse> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/picking-assignments`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al cargar asignaciones"))
  return res.json()
}

export async function saveDispatchPlanPickingAssignments(
  planId: number,
  assignments: {
    related_document_id: number
    load_batch_id: number | null
    oc_document_id?: number | null
    document_number?: number | null
    client_name?: string | null
    document_total?: number | null
  }[],
): Promise<DispatchPlanPickingAssignmentsResponse> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/picking-assignments`,
    {
      method: "PUT",
      headers: getAuthHeaders(),
      body: JSON.stringify({ assignments }),
    },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al guardar asignaciones"))
  return res.json()
}

export async function searchDispatchPlanOrders(
  planId: number,
  q: string,
): Promise<{ dispatch_plan_id: number; q: string; items: DispatchPlanOrderSearchHit[] }> {
  const qs = new URLSearchParams({ q })
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/orders/search?${qs}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al buscar OC"))
  return res.json()
}

export type SupplementalAddPreview = {
  dispatch_plan_id: number
  can_add: boolean
  blocked_reason?: string | null
  has_picking: boolean
  warning?: string | null
  plan_status?: string
  load_organization_status?: string
  uses_supplemental_group?: boolean
  proposed_supplemental_group_name?: string | null
  proposed_supplemental_seq?: number | null
  oc_document_ids?: number[]
  already_in_plan?: number[]
  novel_oc_document_ids?: number[]
  capacity?: {
    capacity_known?: boolean
    overloaded?: boolean
    utilization_pct?: number | null
    known_weight_kg?: number
    truck_max_weight_kg?: number | null
    incomplete_order_count?: number
    unevaluable_order_count?: number
    requires_incomplete_weight_ack?: boolean
    requires_unevaluable_weight_ack?: boolean
    warnings?: string[]
    plan_known_weight_kg?: number
    additional_known_weight_kg?: number
    projected_known_weight_kg?: number
    plan_incomplete_order_count?: number
    plan_unevaluable_order_count?: number
    new_incomplete_order_count?: number
    new_unevaluable_order_count?: number
    new_orders_weight_incomplete?: boolean
    weight_coverage_warnings?: string[]
    new_orders?: Array<{
      oc_document_id: number
      oc_number?: number | null
      client_name?: string | null
      oc_total_amount?: number | null
      sku_distinct?: number
      cantidad_unidades?: number | null
      cantidad_cajas?: number | null
      cajas_equivalentes_confiables?: number | null
      weight_quality?: string
      known_weight_kg?: number | null
      coverage_percent?: number
      productos_sin_peso?: number
      weight_complete?: boolean
      weight_label_es?: string
    }>
  }
  invoicing?: {
    any_invoiced?: boolean
    all_invoiced?: boolean
    picking_pending_invoice?: boolean
    pending_invoice_oc_document_ids?: number[]
    ready_oc_document_ids?: number[]
    items?: Array<{
      oc_document_id: number
      billing_status?: string
      billing_label_es?: string
      ready_for_product_picking?: boolean
      invoice_number?: number | null
    }>
  }
  picking_pending_invoice?: boolean
  requires_incomplete_weight_ack?: boolean
  requires_unevaluable_weight_ack?: boolean
  note_es?: string
}

export async function previewAddDispatchPlanOrder(
  planId: number,
  opts?: { ocDocumentId?: number; ocDocumentIds?: number[] },
): Promise<SupplementalAddPreview> {
  const qs = new URLSearchParams()
  if (opts?.ocDocumentId != null) qs.set("oc_document_id", String(opts.ocDocumentId))
  for (const id of opts?.ocDocumentIds || []) {
    qs.append("oc_document_ids", String(id))
  }
  const q = qs.toString()
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/orders/add-preview${q ? `?${q}` : ""}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al validar plan"))
  return res.json()
}

export async function addDispatchPlanOrder(
  planId: number,
  body: {
    oc_document_id?: number
    oc_document_ids?: number[]
    regenerate_picking?: boolean
    reason?: string
    acknowledge_incomplete_weight?: boolean
    acknowledge_unevaluable_weight?: boolean
  },
): Promise<{
  added?: boolean
  requires_regenerate?: boolean
  warning?: string | null
  picking?: unknown
  plan?: { plan: DispatchPlanSummary }
  message_es?: string
  note_es?: string
  status?: string
  oc_document_ids?: number[]
  oc_numbers?: number[]
  supplemental_group?: {
    load_batch_id?: number
    name?: string
    seq?: number
    presentation_role?: string
  } | null
  picking_ready?: boolean
  supplemental_picking_ready?: boolean
  picking_pending_invoice?: boolean
  picking_updated?: boolean
  picking_version?: number | null
  verification?: {
    oc_document_ids?: number[]
    oc_numbers?: number[]
    oc_count?: number
    supplemental_group_id?: number | null
    supplemental_group_name?: string | null
    additional_known_weight_kg?: number | null
    billing_labels_es?: string[]
    picking_pending_invoice?: boolean
    picking_updated?: boolean
    picking_version?: number | null
    cuadratura_note_es?: string | null
  }
  client_same_route_exceptions?: Array<{
    client_id?: number
    client_name?: string
    message_es?: string
  }>
  capacity?: SupplementalAddPreview["capacity"]
  invoicing?: SupplementalAddPreview["invoicing"]
}> {
  let res: Response
  try {
    res = await fetch(
      `${API_URL}/distribuidora/dispatch-plans/${planId}/orders/add`,
      {
        method: "POST",
        headers: getAuthHeaders(),
        body: JSON.stringify(body),
      },
    )
  } catch (e: unknown) {
    const net = toNetworkAwareError(e)
    throw net instanceof Error ? net : new Error(NETWORK_ERROR_MESSAGE)
  }
  if (!res.ok) {
    const raw = await res.text().catch(() => "")
    const status = res.status
    try {
      const parsed = JSON.parse(raw) as {
        detail?:
          | string
          | { message?: string; code?: string; blocked_reason?: string }
          | Array<{ msg?: string; message?: string }>
      }
      const d = parsed.detail
      if (typeof d === "string") {
        throw new Error(`Error ${status}: ${d}`)
      }
      if (Array.isArray(d) && d.length) {
        const parts = d.map((x) => x.msg || x.message || JSON.stringify(x))
        throw new Error(`Error ${status}: ${parts.join("; ")}`)
      }
      if (d && typeof d === "object" && !Array.isArray(d)) {
        const msg =
          d.message ||
          d.blocked_reason ||
          (d.code ? `Código ${d.code}` : null)
        if (msg) throw new Error(`Error ${status}: ${msg}`)
      }
    } catch (e) {
      if (e instanceof Error && e.message && !e.message.startsWith("{")) throw e
    }
    throw new Error(
      raw
        ? `Error ${status}: ${raw.slice(0, 400)}`
        : `Error ${status} al agregar OC`,
    )
  }
  return res.json()
}

export async function getDispatchPlanPickingRegenerationLog(
  planId: number,
): Promise<{ dispatch_plan_id: number; items: DispatchPlanOrderEvent[] }> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/picking-regeneration-log`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al cargar historial"))
  return res.json()
}

export async function markDispatchPlanPickingGenerated(planId: number): Promise<unknown> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/picking-generated`,
    { method: "POST", headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al actualizar estado del plan")
  }
  return res.json()
}

export type DispatchPlanCuadraturaResult = {
  resumen_pagos?: Record<string, number>
  notas_credito_clp: number
  no_cargados_clp: number
  venta_ajustada_clp: number
  total_recaudado_clp: number
  diferencia_clp: number
  diferencia_status: "green" | "yellow" | "red"
}

export type DispatchPlanCuadraturaDocumentRow = {
  related_document_id?: number | null
  document_number?: number | null
  oc_document_id?: number | null
  client_name?: string
  monto_clp: number
  medio_pago: string
  observacion?: string
  route_order?: number | null
}

export type DispatchPlanCuadraturaCreditNoteV2 = {
  documento: string
  nota_credito: string
  monto: number
  observacion: string
}

export type DispatchPlanCuadraturaNotLoadedV2 = {
  producto: string
  producto_variante?: string
  cantidad: number
  motivo: string
  product_id?: number | null
  variant_id?: number | null
  codigo_barras?: string | null
}

export type DispatchPlanCuadraturaCashCountRow = {
  denominacion_clp: number
  cantidad: number
  subtotal_clp: number
}

export type CuadraturaPickingUpdateDiff = {
  documents_added?: Array<{
    related_document_id?: number | null
    document_number?: number | null
    oc_document_id?: number | null
    client_name?: string
    monto_clp?: number
  }>
  documents_removed?: Array<{
    related_document_id?: number | null
    document_number?: number | null
    monto_clp?: number
    has_financial_work?: boolean
  }>
  documents_modified?: Array<{
    related_document_id?: number | null
    document_number?: number | null
    monto_adopted_clp?: number
    monto_proposed_clp?: number
    delta_clp?: number
  }>
  documents_removed_with_financial_work?: unknown[]
  added_count?: number
  removed_count?: number
  modified_count?: number
  venta_adopted_clp?: number
  venta_proposed_clp?: number
  venta_delta_clp?: number
  has_changes?: boolean
  blocks_auto_drop?: boolean
}

export type CuadraturaPickingUpdate = {
  pending?: boolean
  adopted_picking_id?: number | null
  adopted_picking_version?: number | null
  available_picking_id?: number | null
  available_picking_version?: number | null
  adoption_needs_review?: boolean
  version_drift?: boolean
  documents_added_count?: number
  documents_removed_count?: number
  documents_modified_count?: number
  venta_adopted_clp?: number
  venta_available_clp?: number
  venta_delta_clp?: number
  diff?: CuadraturaPickingUpdateDiff
  write_blocked?: boolean
  close_blocked?: boolean
  message_es?: string | null
}

export type DispatchPlanCuadraturaResponse = {
  dispatch_plan_id: number
  schema_version?: number
  /** false cuando aún no hay fila en dispatch_plan_cuadratura */
  cuadratura_started?: boolean
  persisted?: boolean
  picking_ready?: boolean
  picking_id?: number | null
  picking_version?: number | null
  adopted_picking_id?: number | null
  adopted_picking_version?: number | null
  available_picking_id?: number | null
  available_picking_version?: number | null
  adoption_needs_review?: boolean
  adoption_source?: string
  write_blocked_by_picking_update?: boolean
  picking_update?: CuadraturaPickingUpdate | null
  /** Cabecera del picking (plan, camión, chofer, fecha, sello). */
  header?: DispatchPlanPickingHeader | Record<string, unknown>
  ventas: {
    venta_oc_clp: number
    venta_facturada_clp: number
    venta_picking_clp: number
    amounts_basis_label_es?: string
  }
  documents?: DispatchPlanCuadraturaDocumentRow[]
  resumen_pagos?: Record<string, number>
  resumen_pagos_labels?: Record<string, string>
  medios_pago_options?: string[]
  credit_notes_v2?: DispatchPlanCuadraturaCreditNoteV2[]
  not_loaded_v2?: DispatchPlanCuadraturaNotLoadedV2[]
  cash_count?: DispatchPlanCuadraturaCashCountRow[]
  product_catalog?: {
    product_id?: number | null
    variant_id?: number | null
    producto: string
    variante?: string
    producto_variante: string
    codigo_barras?: string | null
  }[]
  observacion?: string | null
  operational_status?: string
  operational_status_label?: string
  closed_at?: string | null
  closed_by?: string | null
  resultado: DispatchPlanCuadraturaResult
  observacion_required: boolean
  history?: {
    id: number
    version: number
    status: string
    closed_at?: string
    closed_by?: string | null
    observacion?: string | null
    diferencia_clp?: number
    diferencia_status?: string
  }[]
  analytics_meta?: Record<string, unknown>
  /** Legacy v1 */
  pagos?: {
    transferencia_clp: number
    efectivo_clp: number
    cheque_clp: number
    debito_clp: number
  }
  credit_notes?: {
    documento_venta: string
    nota_credito: string
    monto: number
    motivo: string
  }[]
  not_loaded?: {
    cliente: string
    documento: string
    monto: number
    motivo: string
  }[]
  legacy?: Record<string, unknown>
  adopt_status?: string
}

export type CuadraturaListItem = {
  dispatch_plan_id: number
  planning_code?: string
  planning_name?: string
  planning_date?: string
  truck_name?: string
  route_name?: string
  driver_name?: string
  venta_picking_clp?: number
  total_recaudado_clp?: number
  diferencia_clp?: number
  diferencia_status?: string
  cuadratura_status?: string
  operational_status_label?: string
  closed_at?: string | null
}

export async function getDispatchPlanCuadratura(
  planId: number,
): Promise<DispatchPlanCuadraturaResponse> {
  const res = await fetch(`${API_URL}/distribuidora/dispatch-plans/${planId}/cuadratura`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar cuadratura")
  }
  return res.json() as Promise<DispatchPlanCuadraturaResponse>
}

function _cuadraturaErrorMessage(raw: string, fallback: string): string {
  try {
    const parsed = JSON.parse(raw) as {
      detail?: string | { message?: string; code?: string }
    }
    const d = parsed.detail
    if (typeof d === "string") return d
    if (d && typeof d === "object" && d.message) return d.message
  } catch {
    /* keep raw */
  }
  return raw || fallback
}

export async function putDispatchPlanCuadratura(
  planId: number,
  body: {
    schema_version?: number
    observacion?: string | null
    documents?: DispatchPlanCuadraturaDocumentRow[]
    credit_notes_v2?: DispatchPlanCuadraturaCreditNoteV2[]
    not_loaded_v2?: DispatchPlanCuadraturaNotLoadedV2[]
    cash_count?: DispatchPlanCuadraturaCashCountRow[]
    transferencia_clp?: number
    efectivo_clp?: number
    cheque_clp?: number
    debito_clp?: number
    expected_picking_version?: number | null
    adopted_picking_version?: number | null
    credit_notes?: DispatchPlanCuadraturaResponse["credit_notes"]
    not_loaded?: DispatchPlanCuadraturaResponse["not_loaded"]
  },
): Promise<DispatchPlanCuadraturaResponse> {
  const res = await fetch(`${API_URL}/distribuidora/dispatch-plans/${planId}/cuadratura`, {
    method: "PUT",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(_cuadraturaErrorMessage(msg, "Error al guardar cuadratura"))
  }
  return res.json() as Promise<DispatchPlanCuadraturaResponse>
}

export async function adoptDispatchPlanCuadraturaPicking(
  planId: number,
  body?: { expected_available_version?: number | null },
): Promise<DispatchPlanCuadraturaResponse> {
  const res = await fetch(
    `${API_URL}/distribuidora/dispatch-plans/${planId}/cuadratura/adopt-picking`,
    {
      method: "POST",
      headers: getAuthHeaders(),
      body: JSON.stringify(body ?? {}),
    },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(_cuadraturaErrorMessage(msg, "Error al adoptar picking"))
  }
  return res.json() as Promise<DispatchPlanCuadraturaResponse>
}

export async function closeDispatchPlanCuadratura(
  planId: number,
  body?: { observacion?: string | null; closed_by?: string | null },
): Promise<DispatchPlanCuadraturaResponse> {
  const res = await fetch(`${API_URL}/distribuidora/dispatch-plans/${planId}/cuadratura/close`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body ?? {}),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(_cuadraturaErrorMessage(msg, "Error al cerrar cuadratura"))
  }
  return res.json() as Promise<DispatchPlanCuadraturaResponse>
}

export async function listDistribuidoraCuadraturas(params?: {
  status?: "all" | "pending" | "squared" | "with_diff"
  search?: string
  limit?: number
  offset?: number
}): Promise<{ items: CuadraturaListItem[]; count: number }> {
  const qs = new URLSearchParams()
  if (params?.status) qs.set("status", params.status)
  if (params?.search?.trim()) qs.set("search", params.search.trim())
  if (params?.limit != null) qs.set("limit", String(params.limit))
  if (params?.offset != null) qs.set("offset", String(params.offset))
  const res = await fetch(`${API_URL}/distribuidora/cuadraturas?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al listar cuadraturas")
  }
  return res.json() as Promise<{ items: CuadraturaListItem[]; count: number }>
}

/** Fila de GET /distribuidora/orders/purchase/by-document-ids (preview planificación). */
export type DistribuidoraPlanningPreviewItem = {
  document_id: number
  oc_number?: number | null
  client_id?: number | null
  client_name?: string | null
  municipality?: string | null
  address?: string | null
  total_amount?: number | null
  seller?: string | null
  lat?: number | null
  lon?: number | null
}

export async function getDistribuidoraPurchaseByDocumentIds(params: {
  documentIds: number[]
  signal?: AbortSignal
}): Promise<{ items: DistribuidoraPlanningPreviewItem[] }> {
  const ids = params.documentIds.filter((x) => Number.isFinite(x) && x > 0)
  if (ids.length === 0) return { items: [] }
  const qs = new URLSearchParams()
  qs.set("ids", ids.join(","))
  const res = await fetch(
    `${API_URL}/distribuidora/orders/purchase/by-document-ids?${qs}`,
    {
      headers: getAuthHeaders(),
      signal: params.signal,
    },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar órdenes por id")
  }
  return res.json() as Promise<{ items: DistribuidoraPlanningPreviewItem[] }>
}

export type DistribuidoraRoutePlanningBatchResponse = {
  inserted: number
  planning_date: string
  items: Array<Record<string, unknown>>
  summaries: Array<Record<string, unknown>>
  total_clients: number
  total_amount: number
}

export async function postDistribuidoraRoutePlanningBatch(body: {
  planning_date: string
  assignments: { document_id: number; truck: string }[]
}): Promise<DistribuidoraRoutePlanningBatchResponse> {
  const res = await fetch(`${API_URL}/distribuidora/route-planning/batch`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al confirmar planificación")
  }
  return res.json() as Promise<DistribuidoraRoutePlanningBatchResponse>
}

/** GET /distribuidora/sales (planificación / análisis). */
export type DistribuidoraSalesItem = {
  document_id?: number
  document_type_id?: number | null
  emission_date?: string | null
  client_id?: number | null
  municipality?: string | null
  seller_name?: string | null
  /** Neto (factura/boleta + NC negativas). */
  total_amount_net?: number | null
  /** Solo monto de boleta/factura; 0 en NC. */
  total_amount_sales?: number | null
  /** 1 si es venta (tipo 1 o 6), 0 si es NC. */
  is_sale?: number | null
  /** Igual que ``total_amount_net`` (compatibilidad). */
  total_amount?: number | null
  [key: string]: unknown
}

export type DistribuidoraSalesResponse = {
  total: number
  limit: number
  offset: number
  items: DistribuidoraSalesItem[]
}

export async function getDistribuidoraSales(params: {
  start_date?: string
  end_date?: string
  seller?: string
  municipality?: string
  limit?: number
  offset?: number
  signal?: AbortSignal
}): Promise<DistribuidoraSalesResponse> {
  const qs = new URLSearchParams()
  if (params.start_date?.trim()) qs.set("start_date", params.start_date.trim())
  if (params.end_date?.trim()) qs.set("end_date", params.end_date.trim())
  if (params.seller?.trim()) qs.set("seller", params.seller.trim())
  if (params.municipality?.trim()) qs.set("municipality", params.municipality.trim())
  qs.set("limit", String(Math.min(params.limit ?? 1000, 5000)))
  qs.set("offset", String(params.offset ?? 0))
  const res = await fetch(`${API_URL}/distribuidora/sales?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar ventas")
  }
  return res.json() as Promise<DistribuidoraSalesResponse>
}

/** Análisis de clientes (GET /distribuidora/clients*). */
export type DistribuidoraClientConsolidated = {
  client_id: number
  client_name?: string | null
  total_compras?: number
  total_comprado?: number
  ticket_promedio?: number
  primera_compra?: string | null
  ultima_compra?: string | null
  /** Vendedor de la última venta (tipos 1/6) en el período. */
  vendedor?: string | null
}

export type DistribuidoraClientsConsolidatedResponse = {
  items: DistribuidoraClientConsolidated[]
  limit: number
  offset: number
}

/** GET /distribuidora/clientes/analisis — comportamiento, frecuencia mensual, nivel A–E. */
export type DistribuidoraClienteAnalisis = {
  client_id: number
  nombre?: string | null
  fantasy_name?: string | null
  rut_clean?: string | null
  municipality?: string | null
  city?: string | null
  ultima_compra?: string | null
  compra_30_dias?: number
  compra_60_dias?: number
  freq_enero?: number
  freq_febrero?: number
  freq_marzo?: number
  freq_abril?: number
  nivel_cliente?: string
  dias_sin_comprar?: number | null
}

export async function getDistribuidoraClientesAnalisis(params?: {
  limit?: number
  signal?: AbortSignal
}): Promise<{ items: DistribuidoraClienteAnalisis[] }> {
  const qs = new URLSearchParams()
  qs.set("limit", String(Math.min(params?.limit ?? 5000, 10000)))
  const res = await fetch(`${API_URL}/distribuidora/clientes/analisis?${qs}`, {
    headers: getAuthHeaders(),
    signal: params?.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar análisis de clientes")
  }
  return res.json() as Promise<{ items: DistribuidoraClienteAnalisis[] }>
}

/** Descarga GET /distribuidora/clientes/analisis/export (.xlsx). */
export async function downloadDistribuidoraClientesAnalisisExcel(params?: {
  limit?: number
}): Promise<void> {
  const qs = new URLSearchParams()
  qs.set("limit", String(Math.min(params?.limit ?? 10000, 10000)))
  const res = await fetch(`${API_URL}/distribuidora/clientes/analisis/export?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al exportar análisis")
  }
  const blob = await res.blob()
  const cd = res.headers.get("Content-Disposition")
  const m = cd?.match(/filename="([^"]+)"/)
  const name = m?.[1] ?? "analisis_clientes.xlsx"
  const url = URL.createObjectURL(blob)
  const a = document.createElement("a")
  a.href = url
  a.download = name
  a.click()
  URL.revokeObjectURL(url)
}

export async function getDistribuidoraClientsConsolidated(params: {
  start_date?: string
  end_date?: string
  seller?: string
  municipality?: string
  limit?: number
  offset?: number
  signal?: AbortSignal
}): Promise<DistribuidoraClientsConsolidatedResponse> {
  const qs = new URLSearchParams()
  if (params.start_date?.trim()) qs.set("start_date", params.start_date.trim())
  if (params.end_date?.trim()) qs.set("end_date", params.end_date.trim())
  if (params.seller?.trim()) qs.set("seller", params.seller.trim())
  if (params.municipality?.trim()) qs.set("municipality", params.municipality.trim())
  qs.set("limit", String(Math.min(params.limit ?? 1000, 5000)))
  qs.set("offset", String(params.offset ?? 0))
  const res = await fetch(`${API_URL}/distribuidora/clients?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar clientes consolidados")
  }
  return res.json() as Promise<DistribuidoraClientsConsolidatedResponse>
}

export type DistribuidoraClientTop = {
  client_id: number
  client_name?: string | null
  total?: number
}

export async function getDistribuidoraClientsTop(params: {
  limit?: number
  signal?: AbortSignal
}): Promise<{ items: DistribuidoraClientTop[] }> {
  const qs = new URLSearchParams()
  qs.set("limit", String(Math.min(params.limit ?? 20, 1000)))
  const res = await fetch(`${API_URL}/distribuidora/clients/top?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar top clientes")
  }
  return res.json() as Promise<{ items: DistribuidoraClientTop[] }>
}

export type DistribuidoraClientInactive = {
  client_id: number
  client_name?: string | null
  ultima_compra?: string | null
  dias_sin_comprar?: number
  vendedor?: string | null
}

export async function getDistribuidoraClientsInactive(params: {
  days?: number
  limit?: number
  signal?: AbortSignal
}): Promise<{ items: DistribuidoraClientInactive[] }> {
  const qs = new URLSearchParams()
  qs.set("days", String(Math.max(1, params.days ?? 7)))
  qs.set("limit", String(Math.min(params.limit ?? 1000, 5000)))
  const res = await fetch(`${API_URL}/distribuidora/clients/inactive?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar clientes inactivos")
  }
  return res.json() as Promise<{ items: DistribuidoraClientInactive[] }>
}

export type DistribuidoraClientFrequency = {
  client_id: number
  client_name?: string | null
  compras?: number
  frecuencia_dias?: number
}

export async function getDistribuidoraClientsFrequency(params: {
  start_date?: string
  end_date?: string
  seller?: string
  municipality?: string
  limit?: number
  signal?: AbortSignal
}): Promise<{ items: DistribuidoraClientFrequency[] }> {
  const qs = new URLSearchParams()
  if (params.start_date?.trim()) qs.set("start_date", params.start_date.trim())
  if (params.end_date?.trim()) qs.set("end_date", params.end_date.trim())
  if (params.seller?.trim()) qs.set("seller", params.seller.trim())
  if (params.municipality?.trim()) qs.set("municipality", params.municipality.trim())
  qs.set("limit", String(Math.min(params.limit ?? 1000, 5000)))
  const res = await fetch(`${API_URL}/distribuidora/clients/frequency?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar frecuencia")
  }
  return res.json() as Promise<{ items: DistribuidoraClientFrequency[] }>
}

export type DistribuidoraClientSellerSummary = {
  seller_name?: string | null
  clientes?: number
  ventas?: number
  ticket_promedio?: number
  clientes_inactivos?: number
}

export type DistribuidoraDailySale = {
  day?: string | null
  total_net?: number | null
}

export type DistribuidoraRecoverClient = {
  client_id: number
  client_name?: string | null
  vendedor?: string | null
  ultima_compra?: string | null
  dias_sin_comprar?: number
  valor_historico_neto?: number | null
}

export type DistribuidoraClientsDashboardResponse = {
  chart_range: { start: string; end: string; days: number }
  kpi_month: { year: number; month: number; label: string }
  daily_sales: DistribuidoraDailySale[]
  sales_by_seller: DistribuidoraClientSellerSummary[]
  seller_totals: { sellers: number; ventas_total: number }
  kpis: {
    ventas_mes?: number | null
    ticket_mes?: number | null
    clientes_activos?: number | null
  }
  recover_clients: DistribuidoraRecoverClient[]
}

export async function getDistribuidoraClientsDashboard(params: {
  chart_days?: number
  kpi_year?: number
  kpi_month?: number
  recover_min_days?: number
  signal?: AbortSignal
}): Promise<DistribuidoraClientsDashboardResponse> {
  const qs = new URLSearchParams()
  if (params.chart_days != null) qs.set("chart_days", String(params.chart_days))
  if (params.kpi_year != null) qs.set("kpi_year", String(params.kpi_year))
  if (params.kpi_month != null) qs.set("kpi_month", String(params.kpi_month))
  if (params.recover_min_days != null) qs.set("recover_min_days", String(params.recover_min_days))
  const res = await fetch(`${API_URL}/distribuidora/clients/dashboard?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar dashboard comercial")
  }
  return res.json() as Promise<DistribuidoraClientsDashboardResponse>
}

export type DistribuidoraClientsSummarySellersResponse = {
  items: DistribuidoraClientSellerSummary[]
  totals: { sellers: number; ventas_total: number }
}

export async function getDistribuidoraClientsSummarySellers(params: {
  limit?: number
  start_date?: string
  end_date?: string
  /** IDs Bsale separados por coma (ej. 80,85,59,89). */
  seller_ids?: string
  signal?: AbortSignal
}): Promise<DistribuidoraClientsSummarySellersResponse> {
  const qs = new URLSearchParams()
  qs.set("limit", String(Math.min(params.limit ?? 500, 5000)))
  if (params.start_date?.trim()) qs.set("start_date", params.start_date.trim())
  if (params.end_date?.trim()) qs.set("end_date", params.end_date.trim())
  if (params.seller_ids?.trim()) qs.set("seller_ids", params.seller_ids.trim())
  const res = await fetch(`${API_URL}/distribuidora/clients/summary/sellers?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar resumen por vendedor")
  }
  return res.json() as Promise<DistribuidoraClientsSummarySellersResponse>
}

/** Filas genéricas JSON (listados /distribuidora/*). */
export type DistribuidoraRecord = Record<string, unknown>

/** Fila de GET /distribuidora/rutero?vendedor=&dia= */
export type DistribuidoraRuteroFila = {
  id: number
  vendedor?: string | null
  dia_atencion?: string | null
  /** Atención sábado cuando vale ``sabado`` (persistido en ``dia_extra``). */
  dia_extra?: string | null
  orden_manual?: number | null
  orden_ruta?: number | null
  rut?: string | null
  bsale_id?: number | null
  nombre_fantasia?: string | null
  razon_social?: string | null
  direccion?: string | null
  municipality?: string | null
  cliente_nombre?: string | null
  lat?: number | null
  lon?: number | null
  telefono?: string | null
  observaciones?: string | null
  tipo_atencion?: string | null
  activo?: boolean | null
}

/** Query GET /distribuidora/rutero — campos vacíos = sin filtro (todos). */
export type DistribuidoraRuteroQuery = {
  vendedor?: string
  dia?: string
  tipo?: "terreno" | "telefonico"
  geo?: "con" | "sin"
  /** `con` = con dia_atencion asignado; `sin` = sin día (ignora filtro `dia` por día de semana). */
  dia_estado?: "con" | "sin"
  /** `con` = dia_extra sábado; `sin` = sin marca sábado. */
  sabado?: "con" | "sin"
}

export async function getDistribuidoraRutero(
  query: DistribuidoraRuteroQuery,
  signal?: AbortSignal,
): Promise<DistribuidoraRuteroFila[]> {
  const qs = new URLSearchParams()
  const v = query.vendedor?.trim()
  const d = query.dia?.trim()
  if (v) qs.set("vendedor", v)
  if (d) qs.set("dia", d)
  if (query.tipo) qs.set("tipo", query.tipo)
  if (query.geo) qs.set("geo", query.geo)
  if (query.dia_estado) qs.set("dia_estado", query.dia_estado)
  if (query.sabado) qs.set("sabado", query.sabado)
  const res = await fetch(`${API_URL}/distribuidora/rutero?${qs}`, {
    headers: getAuthHeaders(),
    signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar rutero")
  }
  const data = await res.json()
  return Array.isArray(data) ? (data as DistribuidoraRuteroFila[]) : []
}

/** POST /distribuidora/observacion — `cliente_id` = PK `bsale.rutero.id`. */
export async function postDistribuidoraObservacionRutero(body: {
  cliente_id: number
  observaciones: string | null
}): Promise<DistribuidoraRuteroFila> {
  const res = await fetch(`${API_URL}/distribuidora/observacion`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo guardar observaciones")
  }
  return res.json() as Promise<DistribuidoraRuteroFila>
}

/** PATCH /distribuidora/rutero/{id} — `id` = PK `bsale.rutero.id`. */
export async function patchDistribuidoraRuteroTipoAtencion(
  ruteroId: number,
  body: { tipo_atencion: "TERRENO" | "TELEFONICO" },
): Promise<DistribuidoraRuteroFila> {
  const res = await fetch(`${API_URL}/distribuidora/rutero/${ruteroId}`, {
    method: "PATCH",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo actualizar el tipo de atención")
  }
  return res.json() as Promise<DistribuidoraRuteroFila>
}

/** PATCH /distribuidora/rutero/sabado — ``dia_extra`` = ``sabado`` o NULL por RUT. */
export async function patchDistribuidoraRuteroSabado(body: {
  rut_clean: string
  activo: boolean
}): Promise<{ updated: number; rut_clean: string; activo: boolean }> {
  const res = await fetch(`${API_URL}/distribuidora/rutero/sabado`, {
    method: "PATCH",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo actualizar sábado")
  }
  return res.json() as Promise<{ updated: number; rut_clean: string; activo: boolean }>
}

/**
 * @deprecated La UI de pendientes se unificó en `/distribuidora/rutero`. El endpoint backend sigue
 *   disponible por compatibilidad; no uses esta función en pantallas nuevas.
 */
export async function getDistribuidoraPendientes(): Promise<DistribuidoraRecord[]> {
  const res = await fetch(`${API_URL}/distribuidora/pendientes`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar pendientes")
  }
  const data = await res.json()
  return Array.isArray(data) ? data : []
}

/**
 * POST /distribuidora/pendientes/asignar-dia — actualiza `dia_atencion` en bsale.clients.
 * @deprecated Preferir flujos desde Rutero; endpoint conservado por compatibilidad.
 */
export async function postDistribuidoraPendientesAsignarDia(body: {
  bsale_id: number
  dia_atencion: string
}): Promise<DistribuidoraRecord> {
  const res = await fetch(`${API_URL}/distribuidora/pendientes/asignar-dia`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "No se pudo asignar el día")
  }
  return res.json() as Promise<DistribuidoraRecord>
}

/**
 * @deprecated La vista “sin georef” se unificó en Rutero. El endpoint backend sigue disponible.
 */
export async function getDistribuidoraSinGeoref(): Promise<DistribuidoraRecord[]> {
  const res = await fetch(`${API_URL}/distribuidora/sin-georef`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar registros sin georreferencia")
  }
  const data = await res.json()
  return Array.isArray(data) ? data : []
}

/**
 * Descarga GET /distribuidora/sin-georef/export (Excel .xlsx).
 * @deprecated Si se reexpone exportación, hacerlo desde Rutero; función conservada por compatibilidad.
 */
export async function downloadDistribuidoraSinGeorefExcel(): Promise<void> {
  const res = await fetch(`${API_URL}/distribuidora/sin-georef/export`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al exportar Excel")
  }
  const blob = await res.blob()
  const url = URL.createObjectURL(blob)
  try {
    if (typeof document === "undefined") {
      throw new Error("La descarga solo está disponible en el navegador.")
    }
    const a = document.createElement("a")
    a.href = url
    a.download = "sin_georef.xlsx"
    a.rel = "noopener"
    document.body.appendChild(a)
    a.click()
    a.remove()
  } finally {
    URL.revokeObjectURL(url)
  }
}

export async function getSuppliers(name?: string): Promise<Supplier[]> {
  const qs = new URLSearchParams()
  const companyId = getCompanyId()
  if (companyId != null && Number.isFinite(companyId) && companyId > 0) {
    qs.set("company_id", String(companyId))
  }
  if (name && name.trim()) {
    qs.set("name", name.trim())
  }

  const url = qs.toString() ? `${API_URL}/suppliers?${qs.toString()}` : `${API_URL}/suppliers`
  const res = await fetch(url, { headers: getAuthHeaders() })
  if (!res.ok) {
    throw new Error("Error al cargar proveedores")
  }
  const data = await res.json()
  return Array.isArray(data) ? data : []
}

export async function createSupplier(payload: CreateSupplierPayload): Promise<Supplier> {
  const qs = new URLSearchParams()
  const companyId = getCompanyId()
  if (companyId != null && Number.isFinite(companyId) && companyId > 0) {
    qs.set("company_id", String(companyId))
  }
  const url = qs.toString() ? `${API_URL}/suppliers?${qs.toString()}` : `${API_URL}/suppliers`

  const res = await fetch(url, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(payload),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al crear proveedor")
  }
  return res.json()
}

export async function updateSupplier(
  supplierId: number,
  payload: UpdateSupplierPayload,
): Promise<Supplier> {
  const qs = new URLSearchParams()
  const companyId = getCompanyId()
  if (companyId != null && Number.isFinite(companyId) && companyId > 0) {
    qs.set("company_id", String(companyId))
  }
  const base = `${API_URL}/suppliers/${supplierId}`
  const url = qs.toString() ? `${base}?${qs.toString()}` : base

  const res = await fetch(url, {
    method: "PATCH",
    headers: getAuthHeaders(),
    body: JSON.stringify(payload),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al actualizar proveedor")
  }
  return res.json()
}

function resolvePurchaseCompanyId(override?: number | null): number {
  if (override != null && Number.isFinite(override) && override > 0) {
    return override
  }
  const companyId = getCompanyId()
  if (companyId == null || !Number.isFinite(companyId)) {
    throw new Error("Empresa no seleccionada")
  }
  return companyId
}

export async function getPurchaseDataFreshness(companyId: number): Promise<PurchaseDataFreshness> {
  const qs = new URLSearchParams()
  qs.set("company_id", String(companyId))
  const res = await fetch(`${API_URL}/purchase-data-freshness?${qs.toString()}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    throw new Error("No se pudo cargar el estado de los datos")
  }
  return res.json() as Promise<PurchaseDataFreshness>
}

export async function getPurchaseOffices(companyId: number): Promise<PurchaseOfficeRef[]> {
  const qs = new URLSearchParams()
  qs.set("company_id", String(companyId))
  const res = await fetch(`${API_URL}/purchase-offices?${qs.toString()}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    throw new Error("Error al cargar sucursales")
  }
  const data = await res.json()
  const list = Array.isArray(data) ? data : []
  return list.map(
    (o: {
      office_id?: number
      office_name?: string | null
      office_state?: number | null
      is_active?: boolean | null
      label?: string
    }) => {
      const id = Number(o.office_id)
      const rawSt = o.office_state
      const office_state =
        rawSt == null || !Number.isFinite(Number(rawSt)) ? null : Number(rawSt)
      const is_active =
        typeof o.is_active === "boolean"
          ? o.is_active
          : office_state === null
            ? null
            : office_state === 0
      const label =
        typeof o.label === "string" && o.label.trim() ? o.label.trim() : `Sucursal ${id}`
      return {
        office_id: id,
        office_name: o.office_name ?? null,
        office_state,
        is_active,
        label,
      }
    },
  )
}

export async function getPurchaseAnalysis(params: {
  companyId: number
  officeId: number
  supplierId?: number
}): Promise<PurchaseAnalysisRow[]> {
  const qs = new URLSearchParams()
  qs.set("company_id", String(params.companyId))
  qs.set("office_id", String(params.officeId))
  if (params.supplierId != null && Number.isFinite(params.supplierId)) {
    qs.set("supplier_id", String(params.supplierId))
  }
  const res = await fetch(`${API_URL}/purchase-analysis?${qs.toString()}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al cargar análisis de compra")
  }
  const data = await res.json()
  return Array.isArray(data) ? data : []
}

export async function getPurchaseOrders(options?: {
  companyId?: number
  officeId?: number
}): Promise<PurchaseOrderHeader[]> {
  const companyId = resolvePurchaseCompanyId(options?.companyId ?? null)
  const qs = new URLSearchParams()
  qs.set("company_id", String(companyId))
  if (options?.officeId != null && Number.isFinite(options.officeId)) {
    qs.set("office_id", String(options.officeId))
  }
  const res = await fetch(`${API_URL}/purchase-orders?${qs.toString()}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    throw new Error("Error al cargar órdenes de compra")
  }
  const data = await res.json()
  return Array.isArray(data) ? data : []
}

export async function getPurchaseOrder(
  ocId: number,
  options?: { companyId?: number },
): Promise<{
  header: PurchaseOrderHeader
  details: PurchaseOrderDetailRow[]
}> {
  const companyId = resolvePurchaseCompanyId(options?.companyId ?? null)
  const qs = new URLSearchParams()
  qs.set("company_id", String(companyId))
  const res = await fetch(`${API_URL}/purchase-orders/${ocId}?${qs.toString()}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al cargar la OC")
  }
  return res.json()
}

export async function generatePurchaseOrder(
  payload: GeneratePurchaseOrderPayload,
): Promise<{ oc_id: number }> {
  const res = await fetch(`${API_URL}/purchase-orders/generate`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(payload),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al generar la OC")
  }
  return res.json()
}

export async function generatePurchaseOrderFromLines(
  payload: GeneratePurchaseOrderFromLinesPayload,
): Promise<{ oc_id: number }> {
  const res = await fetch(`${API_URL}/purchase-orders/generate-from-lines`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(payload),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al generar la OC")
  }
  return res.json()
}

export async function patchPurchaseOrderStatus(
  ocId: number,
  status: string,
  companyId?: number,
): Promise<{ oc_id: number; status: string }> {
  const cid = resolvePurchaseCompanyId(companyId ?? null)
  const qs = new URLSearchParams()
  qs.set("company_id", String(cid))
  const res = await fetch(`${API_URL}/purchase-orders/${ocId}?${qs.toString()}`, {
    method: "PATCH",
    headers: getAuthHeaders(),
    body: JSON.stringify({ status }),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al actualizar estado")
  }
  return res.json()
}

export async function getPurchaseManualItems(
  officeId: number,
  supplierId?: number,
): Promise<PurchaseManualItem[]> {
  const companyId = getCompanyId()
  if (companyId == null || !Number.isFinite(companyId)) {
    throw new Error("Empresa no seleccionada")
  }
  const qs = new URLSearchParams()
  qs.set("company_id", String(companyId))
  qs.set("office_id", String(officeId))
  if (supplierId != null && Number.isFinite(supplierId)) {
    qs.set("supplier_id", String(supplierId))
  }
  const res = await fetch(`${API_URL}/purchase-manual-items?${qs.toString()}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    throw new Error("Error al cargar ítems manuales")
  }
  const data = await res.json()
  return Array.isArray(data) ? data : []
}

export async function createPurchaseManualItem(
  payload: CreatePurchaseManualItemPayload,
): Promise<PurchaseManualItem> {
  const res = await fetch(`${API_URL}/purchase-manual-items`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(payload),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al crear ítem manual")
  }
  return res.json()
}

export async function deletePurchaseManualItem(itemId: number): Promise<void> {
  const companyId = getCompanyId()
  if (companyId == null || !Number.isFinite(companyId)) {
    throw new Error("Empresa no seleccionada")
  }
  const qs = new URLSearchParams()
  qs.set("company_id", String(companyId))
  const res = await fetch(`${API_URL}/purchase-manual-items/${itemId}?${qs.toString()}`, {
    method: "DELETE",
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al eliminar ítem")
  }
}

/** Tamaño de página por defecto (alineado con el backend). */
export const PRODUCTS_MASTER_PAGE_SIZE = 500

export type ProductPhotoFilter = "all" | "with" | "without"
export interface ProductPhotoInventoryStatus {
  available: boolean
  checked_at: string | null
  file_count: number | null
  source: "github_webp"
}

export type ProductStockFilter = "all" | "with" | "without" | "unknown"
export interface ProductStockInventoryStatus {
  available: boolean
  companies_total: number | null
  companies_with_data: number | null
  latest_sync_at: string | null
  source: string
  scope: string
  reason?: string
}

export interface ProductsMasterPage {
  items: ProductMasterRow[]
  photo_inventory?: ProductPhotoInventoryStatus
  stock_inventory?: ProductStockInventoryStatus
  total: number
  limit: number
  offset: number
}

export interface GetProductsMasterParams {
  company_id?: number
  product_type?: string
  photo_status?: ProductPhotoFilter
  stock_status?: ProductStockFilter
  include_stock?: boolean
  management_page?: boolean
  without_supplier?: boolean
  supplier_id?: number
  search?: string
  logistics_incomplete?: boolean
  limit?: number
  offset?: number
}

export type ProductMasterLogisticsPatch = {
  supplier_id?: number | null
  is_active?: boolean
  units_per_box?: number | null
  weight_box_kg?: number | null
  height_cm?: number | null
  width_cm?: number | null
  length_cm?: number | null
  logistics_completed?: boolean
}

export interface ProductsMasterLogisticsStats {
  total: number
  with_barcode: number
  with_units_per_box: number
  with_supplier: number
  with_weight: number
  with_dimensions: number
  logistics_completed: number
  completeness_pct: number
}

export async function getProductsMasterLogisticsStats(companyId?: number): Promise<ProductsMasterLogisticsStats> {
  const res = await fetch(`${API_URL}/products-master/logistics-stats${companyId ? "?company_id="+companyId : ""}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    throw new Error("Error al cargar estadísticas logísticas")
  }
  return res.json()
}

export async function patchProductMasterById(
  id: number,
  payload: ProductMasterLogisticsPatch,
): Promise<PatchProductMasterResponse> {
  const res = await fetch(`${API_URL}/products-master/id/${id}`, {
    method: "PATCH",
    headers: getAuthHeaders(),
    body: JSON.stringify(payload),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al actualizar producto")
  }
  return res.json()
}

export async function getProductsMaster(
  params?: GetProductsMasterParams,
  signal?: AbortSignal,
): Promise<ProductsMasterPage> {
  const qs = new URLSearchParams()
  if (params?.company_id) qs.set("company_id", String(params.company_id))
  if (params?.without_supplier) {
    qs.set("without_supplier", "true")
  }
  if (params?.product_type?.trim()) qs.set("product_type", params.product_type.trim())
  if (params?.management_page) {
    qs.set("photo_status", params.photo_status ?? "all")
    if (params.include_stock) qs.set("include_stock", "true")
    if (params.stock_status) qs.set("stock_status", params.stock_status)
  }
  if (params?.supplier_id != null && Number.isFinite(params.supplier_id)) {
    qs.set("supplier_id", String(Math.trunc(params.supplier_id)))
  }
  if (params?.search != null && params.search.trim()) {
    qs.set("search", params.search.trim())
  }
  if (params?.logistics_incomplete) {
    qs.set("logistics_incomplete", "true")
  }
  const limit = params?.limit ?? PRODUCTS_MASTER_PAGE_SIZE
  const offset = params?.offset ?? 0
  qs.set("limit", String(limit))
  qs.set("offset", String(offset))
  const suffix = qs.toString() ? `?${qs.toString()}` : ""
  const endpoint = params?.management_page ? "/products-master/management-page" : "/products-master"
  const res = await fetch(`${API_URL}${endpoint}${suffix}`, {
    headers: getAuthHeaders(),
    signal,
    cache: "no-store",
  })
  if (!res.ok) {
    const error = await res.json().catch(() => null)
    throw new Error(typeof error?.detail === "string" ? error.detail : "Error al cargar productos maestros")
  }
  const data = await res.json()
  if (params?.company_id && data?.company_id !== params.company_id) {
    throw new Error("No se pudo verificar la empresa del maestro. Actualiza la API antes de continuar.")
  }
  if (data && Array.isArray(data.items)) {
    return {
      items: data.items,
      photo_inventory: data.photo_inventory,
      stock_inventory: data.stock_inventory,
      total: Number(data.total) || 0,
      limit: Number(data.limit) || limit,
      offset: Number(data.offset) ?? offset,
    }
  }
  return { items: [], total: 0, limit, offset }
}

export async function getProductMasterTypes(signal?: AbortSignal, companyId?: number): Promise<string[]> {
  const res = await fetch(`${API_URL}/products-master/types${companyId ? "?company_id="+companyId : ""}`, { headers: getAuthHeaders(), signal, cache: "no-store" })
  if (!res.ok) throw new Error("No se pudieron cargar los tipos de producto")
  const data = await res.json()
  return Array.isArray(data.items) ? data.items : []
}

/** Total de productos con supplier_id IS NULL (COUNT en servidor, sin traer filas). */
export async function getProductsMasterUnassignedCount(): Promise<number> {
  return getProductsMasterWithoutSupplierCount()
}

export interface PatchProductMasterResponse {
  id?: number
  barcode: string
  supplier_id: number | null
  is_active: boolean
  units_per_box?: number | null
  weight_box_kg?: number | null
  height_cm?: number | null
  width_cm?: number | null
  length_cm?: number | null
  weight_unit_kg?: number | null
  volume_m3?: number | null
  logistics_completed?: boolean
  last_bsale_sync_at?: string | null
  updated_at: string | null
}

export async function patchProductMaster(
  barcode: string,
  payload: ProductMasterLogisticsPatch | { supplier_id: number | null },
): Promise<PatchProductMasterResponse> {
  const encoded = encodeURIComponent(barcode)
  const res = await fetch(`${API_URL}/products-master/${encoded}`, {
    method: "PATCH",
    headers: getAuthHeaders(),
    body: JSON.stringify(payload),
  })
  if (!res.ok) {
    const msg = await res.text()
    throw new Error(msg || "Error al actualizar producto")
  }
  return res.json()
}

export async function getProductsMasterWithoutSupplier(
  search?: string,
  page?: { limit?: number; offset?: number },
): Promise<ProductsMasterPage> {
  const qs = new URLSearchParams()
  qs.set("supplier_id", "null")
  if (search && search.trim()) {
    qs.set("search", search.trim())
  }
  const limit = page?.limit ?? PRODUCTS_MASTER_PAGE_SIZE
  const offset = page?.offset ?? 0
  qs.set("limit", String(limit))
  qs.set("offset", String(offset))
  const res = await fetch(`${API_URL}/products-master?${qs.toString()}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    throw new Error("Error al cargar productos sin proveedor")
  }
  const data = await res.json()
  if (data && Array.isArray(data.items)) {
    return {
      items: data.items,
      total: Number(data.total) || 0,
      limit: Number(data.limit) || limit,
      offset: Number(data.offset) ?? offset,
    }
  }
  return { items: [], total: 0, limit, offset }
}

export async function getProductsMasterWithoutSupplierCount(): Promise<number> {
  const res = await fetch(`${API_URL}/products-master/count-without-supplier`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    throw new Error("Error al contar productos sin proveedor")
  }
  const data = await res.json()
  const n = typeof data?.count === "number" ? data.count : Number(data?.count)
  return Number.isFinite(n) ? n : 0
}

/** Fila de GET /promotions/grid */
export interface PromotionGridRow {
  snapshot_id: number
  promotion_id: number
  activa: boolean
  tipo_producto: string
  producto: string
  variante: string
  codigo_barras: string
  descuento_porcentaje: number | string
  descuento_texto: string
  fecha_inicio: string
  fecha_fin: string
  tipo: string
  observacion: string | null
  canal: string
  estado: string
  company_id: number
  price_list: string | null
  /** Precio lista congelado al crear (ANTES) */
  regular_price: number | string
  /** Precio promocional congelado (AHORA) */
  sale_price: number | string
  precio_normal: number | string
  precio_oferta: number | string
  image_url?: string | null
  /** Preparado: etiqueta generada (local hasta backend) */
  has_label_generated?: boolean
}

export interface GetPromotionsGridParams {
  canal?: string
  tipo?: string
  activa?: boolean
  estado?: string
  company_id?: number
}

export async function getPromotionsGrid(
  params?: GetPromotionsGridParams,
): Promise<PromotionGridRow[]> {
  const qs = new URLSearchParams()
  if (params?.canal?.trim()) qs.set("canal", params.canal.trim().toLowerCase())
  if (params?.tipo?.trim()) qs.set("tipo", params.tipo.trim().toLowerCase())
  if (params?.activa !== undefined) qs.set("activa", String(params.activa))
  if (params?.estado?.trim()) qs.set("estado", params.estado.trim())
  if (params?.company_id != null && Number.isFinite(params.company_id)) {
    qs.set("company_id", String(Math.trunc(params.company_id)))
  }
  const suffix = qs.toString() ? `?${qs.toString()}` : ""
  const res = await fetch(`${API_URL}/promotions/grid${suffix}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const t = await res.text()
    throw new Error(t || "Error al cargar promociones")
  }
  const data = await res.json()
  return Array.isArray(data) ? data : []
}

export interface PromotionItemPayload {
  barcode: string
  tipo_descuento: "porcentaje" | "precio_fijo"
  valor: number
  observacion?: string | null
}

export interface PromotionCompanyPayload {
  company_id: number
  price_list?: string | null
}

export interface CreatePromotionPayload {
  tipo: "oferta" | "remate" | "promocion"
  canal: "ruta" | "detalle"
  fecha_inicio: string
  fecha_fin: string
  activa?: boolean
  items: PromotionItemPayload[]
  companies: PromotionCompanyPayload[]
}

export async function createPromotion(payload: CreatePromotionPayload): Promise<{
  id: number
  items_processed: number
  snapshots_generated: number
  warnings?: string[]
}> {
  const res = await fetch(`${API_URL}/promotions`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify(payload),
  })
  const text = await res.text()
  if (!res.ok) {
    let msg = "Error al crear la promoción"
    try {
      const j = JSON.parse(text) as { detail?: unknown }
      if (j?.detail != null) {
        msg =
          typeof j.detail === "string" ? j.detail : JSON.stringify(j.detail)
      }
    } catch {
      if (text) msg = text
    }
    throw new Error(msg)
  }
  return JSON.parse(text) as {
    id: number
    items_processed: number
    snapshots_generated: number
    warnings?: string[]
  }
}

/** Snapshot vigente (precios congelados) para etiquetas / consulta puntual */
export interface PromotionActiveSnapshot {
  snapshot_id: number
  promotion_id: number
  barcode: string
  company_id: number
  price_list: string | null
  regular_price: number | string
  sale_price: number | string
  tipo: string
  canal: string
  fecha_inicio: string
  fecha_fin: string
  estado: string
}

export async function getActivePromotionSnapshot(
  companyId: number,
  barcode: string,
): Promise<PromotionActiveSnapshot> {
  const qs = new URLSearchParams({
    company_id: String(companyId),
    barcode: barcode.trim(),
  })
  const res = await fetch(`${API_URL}/promotions/active-snapshot?${qs}`, {
    headers: getAuthHeaders(),
  })
  const text = await res.text()
  if (!res.ok) {
    let msg = "No hay promoción activa para este producto"
    try {
      const j = JSON.parse(text) as { detail?: unknown }
      if (typeof j.detail === "string") msg = j.detail
    } catch {
      if (text) msg = text
    }
    throw new Error(msg)
  }
  return JSON.parse(text) as PromotionActiveSnapshot
}

export async function patchPromotionSnapshotSalePrice(
  snapshotId: number,
  salePrice: number,
): Promise<{
  id: number
  promotion_id: number
  barcode: string
  company_id: number
  price_list: string | null
  regular_price: number | string
  sale_price: number | string
  canal: string
  fecha_generado: string
}> {
  const res = await fetch(`${API_URL}/promotions/snapshots/${snapshotId}/sale-price`, {
    method: "PATCH",
    headers: getAuthHeaders(),
    body: JSON.stringify({ sale_price: salePrice }),
  })
  const text = await res.text()
  if (!res.ok) {
    let msg = "Error al actualizar precio promocional"
    try {
      const j = JSON.parse(text) as { detail?: unknown }
      if (typeof j.detail === "string") msg = j.detail
    } catch {
      if (text) msg = text
    }
    throw new Error(msg)
  }
  return JSON.parse(text) as {
    id: number
    promotion_id: number
    barcode: string
    company_id: number
    price_list: string | null
    regular_price: number | string
    sale_price: number | string
    canal: string
    fecha_generado: string
  }
}

export async function togglePromotion(promotionId: number): Promise<{
  id: number
  tipo: string
  canal: string
  fecha_inicio: string
  fecha_fin: string
  activa: boolean
  created_at: string
}> {
  const res = await fetch(`${API_URL}/promotions/${promotionId}/toggle`, {
    method: "PUT",
    headers: getAuthHeaders(),
  })
  const text = await res.text()
  if (!res.ok) {
    throw new Error(text || "Error al actualizar promoción")
  }
  return JSON.parse(text) as {
    id: number
    tipo: string
    canal: string
    fecha_inicio: string
    fecha_fin: string
    activa: boolean
    created_at: string
  }
}

export function logout() {
  if (typeof window !== "undefined") {
    localStorage.removeItem("token")
    localStorage.removeItem("email")
    localStorage.removeItem("role")
    localStorage.removeItem("user_id")
    localStorage.removeItem("company_id")
    localStorage.removeItem("company_name")
    sessionStorage.removeItem("demo_mode")
  }
}

/** Lee claim ``exp`` del JWT sin verificar firma (solo UX; el backend valida). */
function jwtExpSeconds(token: string): number | null {
  try {
    const parts = token.split(".")
    if (parts.length < 2) return null
    const b64 = parts[1].replace(/-/g, "+").replace(/_/g, "/")
    const pad = b64.length % 4 === 0 ? "" : "=".repeat(4 - (b64.length % 4))
    const json = atob(b64 + pad)
    const payload = JSON.parse(json) as { exp?: unknown }
    return typeof payload.exp === "number" ? payload.exp : null
  } catch {
    return null
  }
}

export function isAuthenticated(): boolean {
  if (typeof window === "undefined") return false
  const token = localStorage.getItem("token")
  if (!token) return false
  if (token === LEGACY_DEMO_TOKEN) {
    logout()
    return false
  }
  const exp = jwtExpSeconds(token)
  if (exp != null && exp * 1000 <= Date.now()) {
    logout()
    return false
  }
  return true
}

export function getStoredEmail(): string | null {
  if (typeof window === "undefined") return null
  return localStorage.getItem("email")
}

export function getStoredCompanyName(): string | null {
  if (typeof window === "undefined") return null
  return localStorage.getItem("company_name")
}

export interface LabelPriceStatus {
  updated_at: string | null
  ready: boolean
  message: string | null
  source: string
}

async function labelQuery<T>(
  endpoint: "price-status" | "search",
  companyId: number,
  priceListId: number,
  term?: string,
): Promise<T> {
  const params = new URLSearchParams({
    company_id: String(companyId),
    price_list_id: String(priceListId),
  })
  if (term !== undefined) params.set("term", term)
  const res = await fetch(`${API_URL}/labels/${endpoint}?${params}`, {
    cache: "no-store",
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const err = await res.json().catch(() => ({}))
    throw new Error(typeof err.detail === "string" ? err.detail : "No se pudo consultar la lista de precios.")
  }
  return res.json()
}

export function getLabelPriceStatus(companyId: number, priceListId: number) {
  return labelQuery<LabelPriceStatus>("price-status", companyId, priceListId)
}

export function searchLabelProducts(companyId: number, priceListId: number, term: string) {
  return labelQuery<{
    items: { barcode: string; product_name: string; variant_name: string | null }[]
  }>("search", companyId, priceListId, term)
}

/** Producto resuelto para etiquetas de sucursal (GET /labels/product) */
export interface LabelProductResolved {
  variant_id: number
  barcode: string
  sku: string | null
  product_name: string
  variant_name: string | null
  product_type: string | null
  display_name: string
  price: number | null
  price_list_id: number | null
  price_list_name: string | null
  /** Código leído desde Excel (si difiere del barcode en BD) */
  read_barcode?: string | null
  /** Barcode canónico en BD cuando hubo corrección por ceros */
  matched_barcode?: string | null
  tried_barcodes?: string[] | null
  extra_read_barcodes?: string[] | null
}

export async function lookupLabelProduct(
  companyId: number,
  priceListId: number,
  barcode: string,
): Promise<LabelProductResolved | null> {
  const bc = barcode.trim()
  if (!bc) return null
  const params = new URLSearchParams({
    company_id: String(companyId),
    price_list_id: String(priceListId),
    barcode: bc,
  })
  const res = await fetch(`${API_URL}/labels/product?${params}`, {
    cache: "no-store",
    headers: getAuthHeaders(),
  })
  if (res.status === 404) return null
  if (!res.ok) {
    const err = await res.json().catch(() => ({}))
    throw new Error((err as { detail?: string }).detail || `Error ${res.status}`)
  }
  return res.json()
}

export async function resolveLabelProductsBatch(
  companyId: number,
  priceListId: number,
  items: { barcode: string; quantity?: number }[],
): Promise<{
  resolved: (LabelProductResolved & { quantity: number })[]
  errors: {
    line: number
    barcode: string
    read_barcode?: string
    tried_barcodes?: string[]
    error: string
  }[]
}> {
  const cid = Math.trunc(Number(companyId))
  const plid = Math.trunc(Number(priceListId))
  if (!Number.isFinite(cid) || cid < 1 || !Number.isFinite(plid) || plid < 1) {
    throw new Error("Empresa o lista de precios inválida para resolver etiquetas.")
  }

  const prepared = prepareLabelResolveItems(items)
  if (prepared.length === 0) {
    throw new Error("No hay códigos de barras válidos para importar.")
  }

  const resolved: (LabelProductResolved & { quantity: number })[] = []
  const errors: { line: number; barcode: string; error: string }[] = []
  const chunkSize = 500

  for (let offset = 0; offset < prepared.length; offset += chunkSize) {
    const chunk = prepared.slice(offset, offset + chunkSize)
    const payload = {
      company_id: cid,
      price_list_id: plid,
      items: chunk,
    }
    const res = await fetch(`${API_URL}/labels/resolve`, {
      method: "POST",
      headers: getAuthHeaders(),
      body: JSON.stringify(payload),
    })
    if (!res.ok) {
      const err = await res.json().catch(() => ({}))
      const detail = (err as { detail?: unknown }).detail
      let msg = `Error ${res.status} al resolver etiquetas`
      if (typeof detail === "string") {
        msg = detail
      } else if (Array.isArray(detail)) {
        msg = detail
          .map((d) => {
            const row = d as { loc?: (string | number)[]; msg?: string }
            return `${(row.loc ?? []).join(".")}: ${row.msg ?? "inválido"}`
          })
          .join("; ")
      }
      throw new Error(msg)
    }
    const data = (await res.json()) as {
      resolved: (LabelProductResolved & { quantity: number })[]
      errors: {
        line: number
        barcode: string
        read_barcode?: string
        tried_barcodes?: string[]
        error: string
      }[]
    }
    for (const item of data.resolved) resolved.push(item)
    for (const item of data.errors) {
      errors.push({
        ...item,
        line: item.line + offset,
      })
    }
  }

  return { resolved, errors }
}

/** Fila de GET /labels/price-list-export, con el mismo precio bruto que la etiqueta. */
export interface PriceListExportRow {
  product_type: string | null
  product_name: string | null
  variant_name: string | null
  barcode: string | null
  sku: string | null
  price_gross: number | null
  price_list_name: string | null
  variant_id: number
}

export async function getPriceListExport(
  companyId: number,
  priceListId: number,
): Promise<PriceListExportRow[]> {
  const params = new URLSearchParams({
    company_id: String(companyId),
    price_list_id: String(priceListId),
  })
  const res = await fetch(`${API_URL}/labels/price-list-export?${params}`, {
    cache: "no-store",
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const err = await res.json().catch(() => ({}))
    throw new Error((err as { detail?: string }).detail || `Error ${res.status}`)
  }
  const data = (await res.json()) as { rows: PriceListExportRow[] }
  return data.rows
}

// --- Analítica → Costos ---

export type CostAnalyticsSyncState = {
  company_id: number
  last_admission_ts?: number | null
  last_run_at?: string | null
  last_status?: string | null
  last_message?: string | null
  receptions_inserted?: number
  lines_inserted?: number
  total_lines_processed?: number
}

export type CostOfficeRef = {
  office_id: number
  office_name?: string | null
}

export type CostAnalyticsDashboard = {
  company_id: number
  kpis: {
    variants_total: number
    with_cost: number
    without_cost: number
    zero_cost: number
    receptions_24h: number
    variation_gt_10: number
    variation_gt_20: number
    receptions_processed: number
    lines_processed: number
    products_monitored?: number
    receptions_30d?: number
    avg_cost_company?: number | null
    products_cost_up?: number
    products_cost_down?: number
    opportunities_buy?: number
    opportunities_risk?: number
    opportunities_detected?: number
  }
  last_sync: CostAnalyticsSyncState | null
  offices: CostOfficeRef[]
}

export type CostHistorySearchHit = {
  variant_id: number
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  company_name?: string | null
  average_cost?: number | null
  average_cost_gross?: number | null
}

export type CostHistoryRow = {
  company_id: number
  company_name?: string | null
  office_id?: number | null
  office_name?: string | null
  variant_id: number
  barcode?: string | null
  product_name?: string | null
  variant_name?: string | null
  reception_id: number
  reception_detail_id: number
  document?: string | null
  document_number?: number | null
  admission_date: string
  quantity: number
  cost_net: number
  iva_amount?: number | null
  other_taxes?: number | null
  cost_bruto_erp?: number | null
  average_cost?: number | null
  variation_pct?: number | null
  reception_note?: string | null
  reception_type?: string | null
}

export type CostVariantHistory = {
  company_id: number
  variant_id: number
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  average_cost?: number | null
  average_cost_gross?: number | null
  items: CostHistoryRow[]
  chart_series?: {
    date?: string | null
    cost_net?: number | null
    cost_bruto_erp?: number | null
    average_cost?: number | null
    office_name?: string | null
  }[]
}

export type CostReceptionRow = {
  reception_id: number
  admission_date: string
  company_name?: string | null
  office_id?: number | null
  office_name?: string | null
  document?: string | null
  document_number?: number | null
  products_count: number
  total_quantity: number
  total_cost_net?: number | null
  total_cost_bruto?: number | null
  reception_note?: string | null
  reception_type?: string | null
}

export type CostReceptionDetailLine = {
  reception_detail_id: number
  variant_id: number
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  quantity: number
  cost_net: number
  iva_amount?: number | null
  other_taxes?: number | null
  cost_bruto_erp?: number | null
  average_cost?: number | null
  variation_pct?: number | null
}

export type CostReceptionDetail = CostReceptionRow & {
  items: CostReceptionDetailLine[]
}

export type CostAlertRow = {
  variant_id: number
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  office_id?: number | null
  office_name?: string | null
  cost_net?: number | null
  variation_pct?: number | null
  admission_date?: string | null
  reception_id?: number | null
  average_cost?: number | null
  missing_cost?: boolean
  suspicious_reception?: boolean
  cross_branch_spread?: number | null
  alert_types: string[]
  semaphore: "green" | "yellow" | "red"
}

export type CostOfficeComparison = {
  variant_id: number
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  offices: {
    office_id: number
    office_name?: string | null
    cost_net: number
    cost_bruto_erp?: number | null
    admission_date?: string | null
    reception_id?: number | null
  }[]
  min_cost_net?: number | null
  max_cost_net?: number | null
  max_spread_pct?: number | null
}

export type CostProductRow = {
  variant_id: number
  product_id?: number | null
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  company_name?: string | null
  current_cost?: number | null
  current_cost_gross?: number | null
  average_cost?: number | null
  average_cost_gross?: number | null
  last_reception_date?: string | null
  last_office_name?: string | null
  variation_pct?: number | null
  stock_quantity?: number | null
}

export type CostOpportunityRow = {
  variant_id: number
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  company_name?: string | null
  current_cost?: number | null
  avg_30d?: number | null
  avg_60d?: number | null
  avg_90d?: number | null
  variation_pct_90d?: number | null
  stock_quantity?: number | null
  status?: "oportunidad_compra" | "riesgo_comercial" | null
  status_label?: string | null
  semaphore?: "green" | "yellow" | "red"
  savings_vs_avg?: number | null
  commercial_score?: string
  commercial_score_label?: string
  commercial_score_semaphore?: string
}

export type CostBranchComparisonRow = {
  variant_id: number
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  min_cost?: number | null
  max_cost?: number | null
  offices_count?: number
  internal_variation_pct?: number | null
  semaphore?: "green" | "yellow" | "red"
  offices?: {
    office_id: number
    office_name?: string | null
    cost_net?: number | null
    admission_date?: string | null
    reception_id?: number | null
  }[]
}

export type CostWatchlistRow = {
  variant_id: number
  product_name?: string | null
  variant_name?: string | null
  barcode?: string | null
  company_name?: string | null
  current_cost?: number | null
  avg_90d?: number | null
  variation_pct_90d?: number | null
  last_reception_date?: string | null
  watchlist_status?: string
  watchlist_status_label?: string
  watchlist_semaphore?: string
  commercial_score?: string
  commercial_score_label?: string
  commercial_score_semaphore?: string
}

export type CostActionableAlert = CostAlertRow & {
  action?: string
  action_semaphore?: string
}

export type CostIntelligencePayload = {
  company_id: number
  auto_summary?: {
    period: string
    bullets: string[]
    metrics: Record<string, number>
    featured_product?: CostOpportunityRow | null
  }
  top_opportunities?: CostOpportunityRow[]
  top_risks?: CostOpportunityRow[]
  actionable_alerts?: CostActionableAlert[]
  watchlist?: CostWatchlistRow[]
  opportunity_counts?: { oportunidad_compra: number; riesgo_comercial: number }
}

function requireCompanyId(): number {
  const id = getCompanyId()
  if (id == null) throw new Error("Seleccione una empresa en el dashboard.")
  return id
}

export async function getCostAnalyticsDashboard(
  params?: {
    company_id?: number
    office_id?: number
    date_from?: string
    date_to?: string
  },
): Promise<CostAnalyticsDashboard> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.office_id != null) qs.set("office_id", String(params.office_id))
  if (params?.date_from) qs.set("date_from", params.date_from)
  if (params?.date_to) qs.set("date_to", params.date_to)
  const res = await fetch(`${API_URL}/cost-analytics/dashboard?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar dashboard de costos")
  }
  return res.json() as Promise<CostAnalyticsDashboard>
}

export async function getCostOffices(companyId?: number): Promise<{ items: CostOfficeRef[] }> {
  const cid = companyId ?? requireCompanyId()
  const res = await fetch(`${API_URL}/cost-analytics/offices?company_id=${cid}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) throw new Error("Error al cargar sucursales")
  return res.json() as Promise<{ items: CostOfficeRef[] }>
}

export async function searchCostHistory(
  q: string,
  companyId?: number,
): Promise<{ items: CostHistorySearchHit[]; q: string }> {
  const cid = companyId ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid), q: q.trim() })
  const res = await fetch(`${API_URL}/cost-analytics/history/search?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al buscar historial de costos")
  }
  return res.json() as Promise<{ items: CostHistorySearchHit[]; q: string }>
}

export async function listCostHistory(params?: {
  company_id?: number
  q?: string
  variant_id?: number
  office_id?: number
  date_from?: string
  date_to?: string
  limit?: number
  offset?: number
}): Promise<{ items: CostHistoryRow[]; total: number }> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.q?.trim()) qs.set("q", params.q.trim())
  if (params?.variant_id != null) qs.set("variant_id", String(params.variant_id))
  if (params?.office_id != null) qs.set("office_id", String(params.office_id))
  if (params?.date_from) qs.set("date_from", params.date_from)
  if (params?.date_to) qs.set("date_to", params.date_to)
  if (params?.limit != null) qs.set("limit", String(params.limit))
  if (params?.offset != null) qs.set("offset", String(params.offset))
  const res = await fetch(`${API_URL}/cost-analytics/history?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar historial")
  }
  return res.json() as Promise<{ items: CostHistoryRow[]; total: number }>
}

export async function getCostReceptions(params?: {
  company_id?: number
  date_from?: string
  date_to?: string
  office_id?: number
  document_type?: string
  limit?: number
  offset?: number
}): Promise<{ items: CostReceptionRow[]; total: number; limit: number; offset: number }> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.date_from) qs.set("date_from", params.date_from)
  if (params?.date_to) qs.set("date_to", params.date_to)
  if (params?.office_id != null) qs.set("office_id", String(params.office_id))
  if (params?.document_type?.trim()) qs.set("document_type", params.document_type.trim())
  if (params?.limit != null) qs.set("limit", String(params.limit))
  if (params?.offset != null) qs.set("offset", String(params.offset))
  const res = await fetch(`${API_URL}/cost-analytics/receptions?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar recepciones")
  }
  return res.json() as Promise<{
    items: CostReceptionRow[]
    total: number
    limit: number
    offset: number
  }>
}

export async function getCostReceptionDetail(
  receptionId: number,
  companyId?: number,
): Promise<CostReceptionDetail> {
  const cid = companyId ?? requireCompanyId()
  const res = await fetch(
    `${API_URL}/cost-analytics/receptions/${receptionId}?company_id=${cid}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Recepción no encontrada")
  }
  return res.json() as Promise<CostReceptionDetail>
}

export async function getCostVariantHistory(
  variantId: number,
  companyId?: number,
): Promise<CostVariantHistory> {
  const cid = companyId ?? requireCompanyId()
  const res = await fetch(
    `${API_URL}/cost-analytics/history/variants/${variantId}?company_id=${cid}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar historial de variante")
  }
  return res.json() as Promise<CostVariantHistory>
}

export async function getCostAlerts(
  params?: { company_id?: number; office_id?: number; limit?: number },
): Promise<{ items: CostAlertRow[] }> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.office_id != null) qs.set("office_id", String(params.office_id))
  if (params?.limit != null) qs.set("limit", String(params.limit))
  const res = await fetch(`${API_URL}/cost-analytics/alerts?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar alertas de costo")
  }
  return res.json() as Promise<{ items: CostAlertRow[] }>
}

export async function compareCostOffices(params: {
  company_id?: number
  variant_id?: number
  q?: string
}): Promise<
  | { comparison: CostOfficeComparison }
  | { items: CostOfficeComparison[]; q?: string }
> {
  const cid = params.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params.variant_id != null) qs.set("variant_id", String(params.variant_id))
  if (params.q?.trim()) qs.set("q", params.q.trim())
  const res = await fetch(`${API_URL}/cost-analytics/compare/offices?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al comparar sucursales")
  }
  return res.json()
}

export async function listCostProducts(params?: {
  company_id?: number
  q?: string
  limit?: number
  offset?: number
}): Promise<{ items: CostProductRow[]; total: number }> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.q?.trim()) qs.set("q", params.q.trim())
  if (params?.limit != null) qs.set("limit", String(params.limit))
  if (params?.offset != null) qs.set("offset", String(params.offset))
  const res = await fetch(`${API_URL}/cost-analytics/products?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) throw new Error("Error al cargar productos")
  return res.json() as Promise<{ items: CostProductRow[]; total: number }>
}

export async function listCostOpportunities(params?: {
  company_id?: number
  status?: "oportunidad_compra" | "riesgo_comercial"
  limit?: number
  offset?: number
}): Promise<{
  items: CostOpportunityRow[]
  total: number
  counts: { oportunidad_compra: number; riesgo_comercial: number }
}> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.status) qs.set("status", params.status)
  if (params?.limit != null) qs.set("limit", String(params.limit))
  if (params?.offset != null) qs.set("offset", String(params.offset))
  const res = await fetch(`${API_URL}/cost-analytics/opportunities?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) throw new Error("Error al cargar oportunidades")
  return res.json()
}

export async function listCostBranchComparison(params?: {
  company_id?: number
  q?: string
  limit?: number
}): Promise<{ items: CostBranchComparisonRow[] }> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.q?.trim()) qs.set("q", params.q.trim())
  if (params?.limit != null) qs.set("limit", String(params.limit))
  const res = await fetch(`${API_URL}/cost-analytics/compare/branches?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) throw new Error("Error al comparar sucursales")
  return res.json() as Promise<{ items: CostBranchComparisonRow[] }>
}

export async function getCostMarginImpact(
  variantId: number,
  companyId?: number,
): Promise<Record<string, unknown>> {
  const cid = companyId ?? requireCompanyId()
  const qs = new URLSearchParams({
    company_id: String(cid),
    variant_id: String(variantId),
  })
  const res = await fetch(`${API_URL}/cost-analytics/margin-impact?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) throw new Error("Error al consultar impacto en margen")
  return res.json() as Promise<Record<string, unknown>>
}

export async function getCostIntelligence(
  companyId?: number,
): Promise<CostIntelligencePayload> {
  const cid = companyId ?? requireCompanyId()
  const res = await fetch(`${API_URL}/cost-analytics/intelligence?company_id=${cid}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) throw new Error("Error al cargar inteligencia de costos")
  return res.json() as Promise<CostIntelligencePayload>
}

export async function getCostWatchlistStatus(
  companyId: number,
  variantId: number,
): Promise<{ on_watchlist: boolean }> {
  const qs = new URLSearchParams({
    company_id: String(companyId),
    variant_id: String(variantId),
  })
  const res = await fetch(`${API_URL}/cost-analytics/watchlist/status?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) throw new Error("Error al consultar watchlist")
  return res.json() as Promise<{ on_watchlist: boolean }>
}

export async function addCostWatchlistItem(
  companyId: number,
  variantId: number,
): Promise<Record<string, unknown>> {
  const qs = new URLSearchParams({
    company_id: String(companyId),
    variant_id: String(variantId),
  })
  const res = await fetch(`${API_URL}/cost-analytics/watchlist?${qs}`, {
    method: "POST",
    headers: getAuthHeaders(),
  })
  if (!res.ok) throw new Error("Error al agregar a watchlist")
  return res.json() as Promise<Record<string, unknown>>
}

export async function removeCostWatchlistItem(
  companyId: number,
  variantId: number,
): Promise<Record<string, unknown>> {
  const qs = new URLSearchParams({
    company_id: String(companyId),
    variant_id: String(variantId),
  })
  const res = await fetch(`${API_URL}/cost-analytics/watchlist?${qs}`, {
    method: "DELETE",
    headers: getAuthHeaders(),
  })
  if (!res.ok) throw new Error("Error al quitar de watchlist")
  return res.json() as Promise<Record<string, unknown>>
}

export async function syncCostAnalytics(params?: {
  company_id?: number
  lookback_days?: number
}): Promise<Record<string, unknown>> {
  const qs = new URLSearchParams()
  if (params?.company_id != null) qs.set("company_id", String(params.company_id))
  if (params?.lookback_days != null) qs.set("lookback_days", String(params.lookback_days))
  const suffix = qs.toString() ? `?${qs.toString()}` : ""
  const res = await fetch(`${API_URL}/cost-analytics/sync${suffix}`, {
    method: "POST",
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al sincronizar costos")
  }
  return res.json() as Promise<Record<string, unknown>>
}

/** Tipos read-only del módulo Control de costos (API /cost-analytics/v2/*). */
export type {
  CostV2ReceptionListItem,
  CostV2ReceptionDetail,
  CostV2ReceptionsResponse,
  CostV2ReceptionDetailResponse,
  CostV2SummaryResponse,
  CostV2SummaryBody,
  CostV2ListParams,
  CostV2QualityStatus,
  CostV2WarningCode,
} from "@/lib/costos/control/types"

// --- Logística: auditoría de pesos ---

export type WeightAuditMaster = {
  productos_erp: number
  productos_con_peso: number
  productos_sin_peso: number
  variantes_con_peso: number
  variantes_sin_peso: number
  variantes_total: number
  porcentaje_cobertura: number
}

export type WeightAuditOrderRow = {
  document_id: number
  oc: number
  cliente: string | null
  productos_totales: number
  productos_con_peso: number
  productos_sin_peso: number
  peso_total_kg: number
  porcentaje_cobertura: number
  porcentaje_cobertura_peso?: number
  estado: "completo" | "parcial" | "sin_peso"
}

export type WeightAuditResponse = {
  master: WeightAuditMaster
  orders_summary: {
    ordenes_total: number
    ordenes_completo: number
    ordenes_parcial: number
    ordenes_sin_peso: number
  }
  orders: WeightAuditOrderRow[]
}

export type WeightAuditLineJoinDebug = {
  variant_id: number | null
  product_id: number | null
  barcode: string | null
  codigo_interno: string | null
  weight_unit_kg: number | null
  join_status: string
  pm_id_variant: number | null
  pm_id_barcode: number | null
  peso_unitario_variant_join: number | null
  peso_unitario_barcode_join: number | null
}

export type WeightAuditOrderLine = {
  detail_id: number
  line_number: number | null
  codigo: string | null
  producto: string | null
  cantidad: number
  peso_unitario_kg: number | null
  peso_total_kg: number
  estado: "tiene_peso" | "sin_peso"
  join_debug: WeightAuditLineJoinDebug
}

export type WeightAuditOrderDetail = {
  document_id: number
  oc: number
  cliente: string | null
  productos_totales: number
  productos_con_peso: number
  productos_sin_peso: number
  peso_total_kg: number
  porcentaje_cobertura: number
  estado: "completo" | "parcial" | "sin_peso"
  lines: WeightAuditOrderLine[]
}

export async function getWeightAudit(params?: {
  company_id?: number
  office_id?: number
}): Promise<WeightAuditResponse> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.office_id != null) qs.set("office_id", String(params.office_id))
  const res = await fetch(`${API_URL}/logistics/weight-audit?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar auditoría de pesos")
  }
  return res.json() as Promise<WeightAuditResponse>
}

export async function getWeightAuditOrderDetail(
  documentId: number,
  params?: { company_id?: number; office_id?: number },
): Promise<WeightAuditOrderDetail> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.office_id != null) qs.set("office_id", String(params.office_id))
  const res = await fetch(
    `${API_URL}/logistics/weight-audit/orders/${documentId}?${qs}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar detalle de peso de la OC")
  }
  return res.json() as Promise<WeightAuditOrderDetail>
}

// --- Peso de Órdenes (módulo oficial) ---

export type OrderWeightSearchRow = {
  document_id: number
  oc: number
  emission_date?: string | null
  total_amount?: number | null
  empresa?: string | null
  cliente?: string | null
  codigo_cliente?: number | null
  comuna?: string | null
  peso_total_kg?: number | null
  porcentaje_cobertura?: number | null
  productos_sin_peso?: number | null
  ultimo_calculo?: string | null
  estado: "completa" | "incompleta" | string
  facturada?: boolean
}

export type OrderWeightLineDiagnosis = {
  existe_en_document_details?: boolean
  existe_variant_id?: boolean
  existe_en_v_product_logistics?: boolean
  tiene_peso?: boolean
  tiene_dimensiones?: boolean
  tiene_cajas?: boolean
  tiene_empresa_correcta?: boolean
  join_correcto?: boolean
  join_por_barcode?: boolean
  products_master_id?: number | null
  variant_id?: number | null
  barcode?: string | null
  codigo_interno?: string | null
}

export type OrderWeightMatch = {
  strategy?: string | null
  status?: string | null
  source?: "variant" | "barcode" | string | null
  warning?: string | null
}

export type OrderWeightLine = {
  detail_id: number
  line_number?: number | null
  codigo?: string | null
  producto?: string | null
  variante?: string | null
  cantidad_unitaria: number
  cantidad_cajas?: number | null
  units_per_box?: number | null
  peso_unitario_kg?: number | null
  peso_caja_kg?: number | null
  peso_linea_kg: number
  peso_pct_total?: number
  fuente_peso: string
  estado_linea: string
  products_master_id?: number | null
  variant_id?: number | null
  has_logistics_record?: boolean
  join_debug?: OrderWeightLineDiagnosis
  warnings?: string[]
  match_status?: string | null
  weight_match?: OrderWeightMatch | null
}

export type OrderWeightDetail = {
  document_id: number
  oc: number
  company_id?: number
  office_id?: number
  empresa?: string | null
  cliente?: string | null
  codigo_cliente?: number | null
  total_amount?: number | null
  productos_totales: number
  productos_con_peso: number
  productos_completos?: number
  productos_sin_peso: number
  productos_manuales: number
  productos_estimados: number
  peso_total_kg: number | null
  weight?: {
    value_kg?: number | null
    status?: string
    source?: string | null
    reason?: string | null
    lines_total?: number
    lines_missing_weight?: number
  } | null
  porcentaje_cobertura: number
  estado: string
  semaforo: string
  ultimo_calculo?: string | null
  calculated_by?: string | null
  lines: OrderWeightLine[]
}

export type OrderWeightHistoryRow = {
  user_email?: string | null
  peso_anterior_kg?: number | null
  peso_nuevo_kg?: number | null
  productos_modificados: number
  created_at: string
}

export type ProductMasterLogisticsPatchBody = {
  units_per_box?: number | null
  weight_box_kg?: number | null
  height_cm?: number | null
  width_cm?: number | null
  length_cm?: number | null
  logistics_completed?: boolean | null
}

export async function searchOrderWeights(params?: {
  company_id?: number
  office_id?: number
  oc?: number
  cliente?: string
  codigo_cliente?: string
  date_from?: string
  date_to?: string
  estado?: string
  billing_filter?: "pendientes" | "facturadas" | "todas"
  limit?: number
}): Promise<OrderWeightSearchRow[]> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.office_id != null) qs.set("office_id", String(params.office_id))
  if (params?.oc != null) qs.set("oc", String(params.oc))
  if (params?.cliente) qs.set("cliente", params.cliente)
  if (params?.codigo_cliente) qs.set("codigo_cliente", params.codigo_cliente)
  if (params?.date_from) qs.set("date_from", params.date_from)
  if (params?.date_to) qs.set("date_to", params.date_to)
  if (params?.estado) qs.set("estado", params.estado)
  if (params?.billing_filter) qs.set("billing_filter", params.billing_filter)
  if (params?.limit != null) qs.set("limit", String(params.limit))
  const res = await fetch(`${API_URL}/logistics/order-weights/search?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) throw new Error("Error al buscar órdenes")
  return res.json() as Promise<OrderWeightSearchRow[]>
}

export async function getOrderWeight(
  documentId: number,
  params?: { company_id?: number; office_id?: number; line_filter?: string },
): Promise<OrderWeightDetail> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.office_id != null) qs.set("office_id", String(params.office_id))
  if (params?.line_filter) qs.set("line_filter", params.line_filter)
  const res = await fetch(`${API_URL}/logistics/order-weights/${documentId}?${qs}`, {
    headers: getAuthHeaders(),
  })
  if (!res.ok) {
    const body = await res.json().catch(() => null)
    const detail =
      body && typeof body === "object" && typeof (body as { detail?: unknown }).detail === "string"
        ? (body as { detail: string }).detail
        : null
    throw new Error(
      detail ||
        `No fue posible cargar los productos de esta preorden (HTTP ${res.status}).`,
    )
  }
  return res.json() as Promise<OrderWeightDetail>
}

export async function recalculateOrderWeight(
  documentId: number,
  params?: { company_id?: number; office_id?: number },
): Promise<OrderWeightDetail> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({ company_id: String(cid) })
  if (params?.office_id != null) qs.set("office_id", String(params.office_id))
  const res = await fetch(
    `${API_URL}/logistics/order-weights/${documentId}/recalculate?${qs}`,
    { method: "POST", headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error("Error al recalcular orden")
  return res.json() as Promise<OrderWeightDetail>
}

export async function recalculateOrderWeightsBatch(body: {
  document_ids: number[]
  company_id?: number
  office_id?: number
  plan_session_id?: string
  motivo?: string
}): Promise<{
  recalculated: number
  peso_anterior_kg: number
  peso_nuevo_kg: number
  items: { document_id: number; peso_total_kg?: number; porcentaje_cobertura?: number }[]
}> {
  const res = await fetch(`${API_URL}/logistics/order-weights/recalculate-batch`, {
    method: "POST",
    headers: { ...getAuthHeaders(), "Content-Type": "application/json" },
    body: JSON.stringify({
      company_id: body.company_id ?? requireCompanyId(),
      office_id: body.office_id ?? 1,
      document_ids: body.document_ids,
      plan_session_id: body.plan_session_id,
      motivo: body.motivo,
    }),
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al recalcular pesos")
  }
  return res.json()
}

export async function patchOrderWeightProduct(
  productsMasterId: number,
  documentId: number,
  body: ProductMasterLogisticsPatchBody,
  params?: { company_id?: number; office_id?: number },
): Promise<{ product: Record<string, unknown>; order: OrderWeightDetail }> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({
    company_id: String(cid),
    document_id: String(documentId),
  })
  if (params?.office_id != null) qs.set("office_id", String(params.office_id))
  const res = await fetch(
    `${API_URL}/logistics/order-weights/products/${productsMasterId}?${qs}`,
    {
      method: "PATCH",
      headers: { ...getAuthHeaders(), "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  )
  if (!res.ok) throw new Error("Error al guardar logística del producto")
  return res.json()
}

export async function createOrderWeightLogistics(
  variantId: number,
  documentId: number,
  params?: { company_id?: number; office_id?: number },
): Promise<{ product: Record<string, unknown>; order: OrderWeightDetail }> {
  const cid = params?.company_id ?? requireCompanyId()
  const qs = new URLSearchParams({
    document_id: String(documentId),
    office_id: String(params?.office_id ?? 1),
  })
  const res = await fetch(
    `${API_URL}/logistics/order-weights/products/create-from-variant?${qs}`,
    {
      method: "POST",
      headers: { ...getAuthHeaders(), "Content-Type": "application/json" },
      body: JSON.stringify({ variant_id: variantId, company_id: cid }),
    },
  )
  if (!res.ok) throw new Error("Error al crear ficha logística")
  return res.json()
}

export async function getOrderWeightHistory(
  documentId: number,
  limit = 20,
): Promise<OrderWeightHistoryRow[]> {
  const res = await fetch(
    `${API_URL}/logistics/order-weights/${documentId}/history?limit=${limit}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error("Error al cargar historial")
  return res.json() as Promise<OrderWeightHistoryRow[]>
}

export function orderWeightExportUrl(documentId: number, companyId?: number): string {
  const cid = companyId ?? getCompanyId() ?? 3
  return `${API_URL}/logistics/order-weights/${documentId}/export?company_id=${cid}`
}

// --- Analítica comercial vendedores ---

export type CommercialKpiCompare = {
  current: number
  previous: number
  delta_abs: number
  delta_pct: number
  trend: "up" | "down" | "flat"
}

export type CommercialDashboardResponse = {
  period: { from: string; to: string }
  compare_period: { from: string; to: string }
  document_types: { boleta: number; factura: number; nota_credito_excluded: number }
  kpis: Record<string, CommercialKpiCompare | null>
  client_classification: {
    activos: number
    nuevos: number
    recuperados: number
    perdidos: number
    en_riesgo: number
  }
  daily_sales: { day: string; venta_neta: number; clientes: number }[]
}

export type CommercialEstadoCard = {
  key: string
  label: string
  value: number
  previous: number | null
  delta_pct: number
  format: "currency" | "number" | "percent"
  trend: "up" | "down" | "flat"
}

export type CommercialDailyMission = {
  mission_type: string
  titulo: string
  subtitulo?: string | null
  monto_estimado?: number | null
  probabilidad?: number
  probabilidad_label?: string
  accion?: string | null
  prioridad: string
  client_id?: number | null
  seller_name?: string | null
  impacto_economico?: number
  detalle?: string
  producto_comprado?: string | null
  producto_recomendado?: string | null
}

export type CommercialExecutiveCard = {
  emoji: string
  titulo: string
  descripcion: string
  monto_estimado: number | null
  prioridad: string
  action_label: string
  seller: string | null
  client_id: number | null
  tipo: string
}

export type CommercialRadarBlock = {
  id: string
  titulo: string
  cantidad: number
  monto: number
  prioridad: string
  color: string
}

export type CommercialRadarStructured = {
  clientes_perdidos: { cantidad: number; monto: number; prioridad: string }
  clientes_riesgo: { cantidad: number; monto: number; prioridad: string }
  cross_selling: { cantidad: number; monto: number; prioridad: string }
  productos: { cantidad: number; monto: number; prioridad: string }
  nuevos: { cantidad: number; monto: number; prioridad: string }
  vip: { cantidad: number; monto: number; prioridad: string }
  oportunidades: { cantidad: number; monto: number; prioridad: string }
}

export type CommercialAgendaTask = {
  tipo: string
  vendedor: string | null
  cliente: string | null
  client_id: number | null
  comuna: string | null
  motivo: string
  prioridad: string
  score: number
  potencial_economico: number
  dias_sin_compra: number | null
  ultima_compra: string | null
  accion_sugerida: string
  categorias_sugeridas: string[]
  productos_sugeridos: string[]
  purchase_probability?: number
  probabilidad_recuperacion?: number
  segmento?: string
  potential_monthly?: number
}

export type CommercialAlert = {
  tipo: string
  prioridad: string
  mensaje: string
  cliente: string | null
  client_id: number | null
  vendedor: string | null
  accion: string
}

export type CommercialRouteTarget = {
  seller_name: string
  meta: number
  venta_actual: number
  proyeccion: number
  clientes_pendientes: number
  potencial: number
  cumplimiento_pct: number
  aporte_necesario: number
}

export type CommercialRankingRow = CommercialSellerRow & {
  score_explanation: {
    positives: string[]
    negatives: string[]
    stars: number
    status_label: string
  }
  stars: number
}

export type CommercialCrmLayer = {
  estado_hoy: {
    cards: CommercialEstadoCard[]
    venta_proyectada: number
    meta_mes: number
    monto_recuperacion_potencial: number
    clientes_recuperados: number
    clientes_perdidos: number
  }
  executive_cards: CommercialExecutiveCard[]
  daily_missions: CommercialDailyMission[]
  forecast: {
    meta: number
    proyeccion: number
    cumplimiento_pct: number
    faltan: number
    seller_aportes: { seller_name: string; aporte_necesario: number; venta_actual: number; variacion_pct: number }[]
  }
  radar: CommercialRadarStructured
  radar_blocks?: CommercialRadarBlock[]
  ranking: CommercialRankingRow[]
  ia_comercial: { seller_name: string | null; parrafos: string[]; monto_estimado: number | null }[]
  timeline: { meses: { mes: string; venta: number; clientes: number; ticket_promedio: number; documentos: number }[] }
  objetivos_diarios: {
    titulo: string
    visitar_clientes: number
    recuperar_clientes: number
    cross_selling: number
    monto_potencial: number
    misiones_prioritarias: CommercialDailyMission[]
  }
  gamificacion: { badges: { label: string; seller_name: string; metric: string }[] }
  actividad_reciente: { hora: string; texto: string; tipo: string; client_id?: number | null }[]
  opportunities: CommercialOpportunity[]
  agenda?: {
    tareas: CommercialAgendaTask[]
    vendedores: { seller_name: string; tareas: CommercialAgendaTask[]; total_tareas: number; potencial_total: number }[]
    total_tareas: number
  }
  alerts?: CommercialAlert[]
  route_targets?: CommercialRouteTarget[]
}

export type CommercialSellerRow = {
  seller_name: string
  seller_id: number | null
  venta_actual: number
  venta_anterior: number
  variacion_pct: number
  clientes_unicos_actual: number
  clientes_unicos_anterior: number
  clientes_unicos_variacion_pct?: number
  clientes_nuevos: number
  clientes_perdidos: number
  clientes_recuperados: number
  ticket_promedio: number
  productos_distintos: number
  categorias_vendidas: number
  commercial_score?: number
  score_status?: string
  score_status_label?: string
  accion_sugerida?: string
}

export type CommercialInsight = {
  tipo: string
  prioridad: string
  titulo: string
  descripcion: string
  monto_estimado: number | null
  seller: string | null
  client_id: number | null
  action_label: string
}

export type CommercialAttackItem = {
  prioridad: string
  motivo: string
  accion: string
  monto_estimado: number | null
  client_id?: number | null
  client_name?: string | null
  seller_name?: string | null
  producto?: string | null
}

export type CommercialOpportunity = {
  tipo: string
  titulo: string
  cliente: string | null
  vendedor: string | null
  producto: string | null
  categoria: string | null
  monto_estimado: number | null
  prioridad: string
  explicacion: string
  accion_sugerida: string
  client_id?: number | null
}

export type CommercialBundleMeta = {
  generated_at: string
  company_id: number
  office_id: number
  date_from: string
  date_to: string
  previous_date_from: string
  previous_date_to: string
  rows_analyzed: number
  documents_analyzed: number
  clients_analyzed: number
  products_analyzed: number
  execution_ms: number
}

export type CommercialFilterOptions = {
  sellers: string[]
  cities: string[]
  document_types: { id: string; label: string; document_type_id?: number }[]
}

export type CommercialAnalyticsParams = {
  company_id?: number
  office_id?: number
  date_from: string
  date_to: string
  compare_date_from?: string
  compare_date_to?: string
  seller?: string
  city?: string
  client_id?: number
  document_type?: string
  bsale_dashboard_total?: number
  limit?: number
  signal?: AbortSignal
}

function commercialAnalyticsQs(params: CommercialAnalyticsParams): URLSearchParams {
  const qs = new URLSearchParams({
    company_id: String(params.company_id ?? 3),
    office_id: String(params.office_id ?? 1),
    date_from: params.date_from,
    date_to: params.date_to,
  })
  if (params.compare_date_from) qs.set("compare_date_from", params.compare_date_from)
  if (params.compare_date_to) qs.set("compare_date_to", params.compare_date_to)
  if (params.seller) qs.set("seller", params.seller)
  if (params.city) qs.set("city", params.city)
  if (params.client_id != null) qs.set("client_id", String(params.client_id))
  if (params.document_type) qs.set("document_type", params.document_type)
  if (params.bsale_dashboard_total != null && !Number.isNaN(params.bsale_dashboard_total)) {
    qs.set("bsale_dashboard_total", String(params.bsale_dashboard_total))
  }
  if (params.limit != null) qs.set("limit", String(params.limit))
  return qs
}

export async function getCommercialFilterOptions(signal?: AbortSignal): Promise<CommercialFilterOptions> {
  const res = await fetch(`${API_URL}/analytics/commercial/filter-options`, {
    headers: getAuthHeaders(),
    signal,
  })
  if (!res.ok) throw new Error("Error al cargar filtros comerciales")
  return res.json()
}

export type CommercialAnalysisScope = {
  company: string
  office: string
  seller_count: number
  document_types: number[]
  credit_notes_discount_sales: boolean
  active_sellers: string[]
}

export type CommercialBundleResponse = {
  meta: CommercialBundleMeta
  analysis_scope?: CommercialAnalysisScope
  crm?: CommercialCrmLayer
  alerts?: CommercialAlert[]
  dashboard: CommercialDashboardResponse
  summary: {
    title: string
    bullets: string[]
    insights: CommercialInsight[]
    period: { from: string; to: string }
    compare_period: { from: string; to: string }
  }
  attack_plan: {
    top_clients_to_recover: CommercialAttackItem[]
    top_clients_at_risk: CommercialAttackItem[]
    top_cross_selling: CommercialAttackItem[]
    top_products_to_push: CommercialAttackItem[]
    top_sellers_to_review: CommercialAttackItem[]
  }
  opportunities: CommercialOpportunity[]
  seller_performance: {
    items: CommercialSellerRow[]
    rankings: Record<string, string[]>
    client_classification_total: Record<string, number>
    period: { from: string; to: string }
    compare_period: { from: string; to: string }
  }
  unique_clients: {
    items: {
      client_id: number
      client_name: string
      seller_name: string
      status: string
      venta_actual: number
      venta_anterior?: number
      client_score?: number
      client_health?: string
      client_health_label?: string
      dias_sin_comprar?: number | null
      ticket_promedio?: number
    }[]
    summary: Record<string, number>
  }
  lost_clients: Awaited<ReturnType<typeof getCommercialLostClients>>
  recovered_clients: { items: { client_id: number; client_name: string; status: string }[]; total: number }
  cross_selling: Awaited<ReturnType<typeof getCommercialCrossSelling>>
  product_performance: Awaited<ReturnType<typeof getCommercialProductPerformance>>
}

export async function getCommercialBundle(
  params: CommercialAnalyticsParams & {
    seller_limit?: number
    unique_limit?: number
    lost_limit?: number
    cross_limit?: number
    product_limit?: number
  },
): Promise<CommercialBundleResponse> {
  const qs = commercialAnalyticsQs(params)
  if (params.seller_limit != null) qs.set("seller_limit", String(params.seller_limit))
  if (params.unique_limit != null) qs.set("unique_limit", String(params.unique_limit))
  if (params.lost_limit != null) qs.set("lost_limit", String(params.lost_limit))
  if (params.cross_limit != null) qs.set("cross_limit", String(params.cross_limit))
  if (params.product_limit != null) qs.set("product_limit", String(params.product_limit))
  const res = await fetch(`${API_URL}/analytics/commercial/bundle?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar analítica comercial")
  }
  return res.json()
}

export type CommercialValidationDelta = {
  current: number
  previous: number
  delta_abs: number
  delta_pct: number
}

export type CommercialValidationReconcileRow = {
  concept?: string
  erp: number
  bsale: number
  delta: number
  status: "ok" | "error"
}

export type CommercialValidationCoverageRow = {
  metric: string
  erp: string | number | null
  bsale: string | number | null
  match: boolean
}

export type CommercialValidationSellerReconcile = {
  seller_id: number
  seller: string
  facturas: number
  boletas: number
  notas_credito: number
  venta_erp: number
  venta_bsale: number
  delta: number
  clientes: number
  ticket: number
  status: "ok" | "error"
}

export type CommercialValidationDailyRow = {
  date: string
  erp: number
  bsale: number
  delta: number
  status: "ok" | "error"
}

export type CommercialValidationDocumentRow = {
  document_id: number
  number: number | string | null
  document_type: string
  document_type_id: number
  client: string
  seller: string
  erp: number
  bsale: number
  delta: number
  status: "ok" | "error"
  url?: string | null
}

export type CommercialValidationClientRow = {
  client_id: number
  client: string
  erp: number
  bsale: number
  delta: number
  documentos: number
  ticket: number
  ultima_compra: string | null
  status: "ok" | "error"
}

export type CommercialValidationProductRow = {
  variant_id: number
  product: string
  qty_erp: number
  qty_bsale: number
  amount_erp: number
  amount_bsale: number
  delta: number
  status: "ok" | "error"
}

export type CommercialValidationAutoRule = {
  rule_id: string
  label: string
  severity: "ok" | "warning" | "error"
  count: number
  message: string
}

export type CommercialValidationDifferenceItem = {
  priority: "high" | "medium" | "low"
  type: string
  description: string
  impact: number
  anchor: string
}

export type CommercialValidationAuditStatus = {
  state: "VALIDATED" | "MINOR_DIFFERENCES" | "MAJOR_DIFFERENCES"
  label: string
  emoji: string
  precision_percent: number
  progress_percent: number
  progress_label: string
  validated: boolean
}

export type CommercialValidationBsaleInterpretation = {
  crm_metrics: {
    ventas_facturas: number
    ventas_boletas: number
    notas_credito: number
    ventas_brutas: number
    ventas_netas: number
    notas_credito_count: number
  }
  dashboard_reference: {
    bsale_dashboard_total: number | null
    provided: boolean
  }
  likely_dashboard_metric: {
    metric: "gross" | "net" | null
    label: string | null
    match_percent_gross: number | null
    match_percent_net: number | null
    options: {
      key: "gross" | "net"
      label: string
      match_percent: number | null
      selected: boolean
    }[]
  }
  comparison_scenarios: {
    id: string
    label: string
    formula: string
    value: number
  }[]
  diagnosis: {
    status: "ok" | "warning" | "info"
    message: string
    crm_ventas_netas: number
    crm_ventas_brutas: number
    nc_period_total: number
    delta_dashboard_vs_crm_net: number | null
    delta_explained_by_nc: boolean
    unexplained_delta: number | null
  }
  credit_notes: {
    document_id: number
    number: number | string | null
    date: string | null
    client: string
    seller: string
    amount: number
    origin_document: string | null
    origin_document_id: number | null
    origin_in_period: boolean
    discounted_by_crm: boolean
    likely_subtracted_in_bsale_dashboard: boolean
    likely_visible_in_bsale_dashboard: boolean
  }[]
}

export type CommercialValidationResponse = {
  audit_status: CommercialValidationAuditStatus
  data_coverage: CommercialValidationCoverageRow[]
  commercial_reconciliation: (CommercialValidationReconcileRow & { concept: string })[]
  seller_reconciliation: CommercialValidationSellerReconcile[]
  daily_reconciliation: CommercialValidationDailyRow[]
  documents_by_day: Record<string, CommercialValidationDocumentRow[]>
  client_reconciliation: CommercialValidationClientRow[]
  product_reconciliation: CommercialValidationProductRow[]
  auto_audit_rules: CommercialValidationAutoRule[]
  difference_items: CommercialValidationDifferenceItem[]
  bsale_interpretation?: CommercialValidationBsaleInterpretation
  scope: {
    company_id: number
    company_name: string
    office_id: number
    office_name: string
    active_sellers: { id: number; name: string }[]
  }
  period: { from: string; to: string }
  compare_period: {
    current: { from: string; to: string; days: number }
    previous: { from: string; to: string; days: number }
    method: string
    same_length: boolean
  }
  comparison: {
    period_meta: CommercialValidationResponse["compare_period"]
    current: Record<string, string | number | null>
    previous: Record<string, string | number | null>
    deltas: {
      venta_neta: CommercialValidationDelta
      clientes_unicos: CommercialValidationDelta
      documentos_total: CommercialValidationDelta
      unidades_netas: CommercialValidationDelta
      ticket_promedio: CommercialValidationDelta
    }
  }
  temporal_coverage: {
    first_document_date: string | null
    last_document_date: string | null
    days_covered: number
  }
  documents: {
    total: number
    facturas: number
    boletas: number
    notas_credito: number
  }
  clients: {
    unique_clients: number
    active_clients: number
    inactive_clients: number
  }
  products: {
    unique_products: number
    total_lines: number
    unidades_netas: number
  }
  ventas_netas: {
    facturas: number
    boletas: number
    notas_credito: number
    ventas_netas: number
    ticket_promedio: number
    formula_check: number
  }
  seller_distribution: {
    seller: string
    seller_id: number
    documents: number
    clients: number
    notas_credito: number
    ticket_promedio: number
    ventas_netas: CommercialValidationDelta
    out_of_scope?: boolean
  }[]
  audit_checks: {
    severity: "ok" | "info" | "warning" | "error"
    metric: string
    message: string
    delta_abs: number | null
    delta_pct: number | null
    possible_cause: string | null
    seller: string | null
    document_type: string | null
  }[]
  validation: {
    status: string
    engine_version: string
    audit_engine_version?: string
    sales_scope_version: string
    comparison_method?: string
    generated_at: string
    execution_ms: number
  }
}

export async function getCommercialValidation(
  params: CommercialAnalyticsParams,
): Promise<CommercialValidationResponse> {
  const res = await fetch(`${API_URL}/analytics/commercial/validation?${commercialAnalyticsQs(params)}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) {
    const msg = await res.text().catch(() => "")
    throw new Error(msg || "Error al cargar validación comercial")
  }
  return res.json()
}

export async function getCommercialDashboard(
  params: CommercialAnalyticsParams,
): Promise<CommercialDashboardResponse> {
  const res = await fetch(`${API_URL}/analytics/commercial/dashboard?${commercialAnalyticsQs(params)}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) throw new Error("Error al cargar dashboard comercial")
  return res.json()
}

export async function getCommercialSummary(params: CommercialAnalyticsParams): Promise<{
  title: string
  bullets: string[]
  period: { from: string; to: string }
  compare_period: { from: string; to: string }
}> {
  const res = await fetch(`${API_URL}/analytics/commercial/summary?${commercialAnalyticsQs(params)}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) throw new Error("Error al cargar resumen comercial")
  return res.json()
}

export async function getCommercialSellerPerformance(params: CommercialAnalyticsParams): Promise<{
  items: CommercialSellerRow[]
  rankings: Record<string, string[]>
  client_classification_total: Record<string, number>
  period: { from: string; to: string }
  compare_period: { from: string; to: string }
}> {
  const res = await fetch(
    `${API_URL}/analytics/commercial/seller-performance?${commercialAnalyticsQs(params)}`,
    { headers: getAuthHeaders(), signal: params.signal },
  )
  if (!res.ok) throw new Error("Error al cargar rendimiento vendedores")
  return res.json()
}

export async function getCommercialUniqueClients(params: CommercialAnalyticsParams): Promise<{
  items: {
    client_id: number
    client_name: string
    municipality: string
    seller_name: string
    venta_actual: number
    status: string
  }[]
  summary: Record<string, number>
}> {
  const res = await fetch(
    `${API_URL}/analytics/commercial/unique-clients?${commercialAnalyticsQs(params)}`,
    { headers: getAuthHeaders(), signal: params.signal },
  )
  if (!res.ok) throw new Error("Error al cargar clientes únicos")
  return res.json()
}

export async function getCommercialLostClients(params: CommercialAnalyticsParams): Promise<{
  items: {
    client_id: number
    client_name: string
    seller_name: string
    municipality: string
    ultima_compra: string | null
    dias_sin_comprar: number
    promedio_compra_mensual: number
    ticket_promedio: number
    productos_habituales: string[]
    prioridad: string
    accion_sugerida: string
  }[]
}> {
  const res = await fetch(
    `${API_URL}/analytics/commercial/lost-clients?${commercialAnalyticsQs(params)}`,
    { headers: getAuthHeaders(), signal: params.signal },
  )
  if (!res.ok) throw new Error("Error al cargar clientes perdidos")
  return res.json()
}

export async function getCommercialCrossSelling(params: CommercialAnalyticsParams): Promise<{
  items: {
    client_id: number
    client_name: string
    seller_name: string
    producto_comprado: string
    producto_recomendado: string
    motivo: string
    prioridad: string
  }[]
  total: number
}> {
  const res = await fetch(
    `${API_URL}/analytics/commercial/cross-selling?${commercialAnalyticsQs(params)}`,
    { headers: getAuthHeaders(), signal: params.signal },
  )
  if (!res.ok) throw new Error("Error al cargar cross-selling")
  return res.json()
}

export async function getCommercialProductPerformance(
  params: CommercialAnalyticsParams,
): Promise<{
  seller: string | null
  top_products: { producto: string; unidades: number; clientes: number; venta: number }[]
  oportunidades: {
    producto: string
    clientes_empresa: number
    clientes_vendedor: number
    brecha: number
  }[]
  caida_fuerte: { venta_actual: number; venta_anterior: number; variacion_pct: number }[]
}> {
  const res = await fetch(
    `${API_URL}/analytics/commercial/product-performance?${commercialAnalyticsQs(params)}`,
    { headers: getAuthHeaders(), signal: params.signal },
  )
  if (!res.ok) throw new Error("Error al cargar productos")
  return res.json()
}

export async function getCommercialClientProfile(
  clientId: number,
  params: Pick<CommercialAnalyticsParams, "date_from" | "date_to" | "document_type" | "signal">,
): Promise<{
  client: {
    client_id: number
    client_name: string
    municipality: string
    seller_name: string
    ultima_compra: string | null
    frecuencia_dias: number | null
    ticket_promedio: number
    venta_total: number
    total_compras: number
    client_score?: number
    client_health?: string
    client_health_label?: string
    status?: string
    dias_sin_comprar?: number
    venta_periodo_actual?: number
    venta_periodo_anterior?: number
    probabilidad_abandono?: number
    probabilidad_recuperacion?: number
    potencial_mensual?: number
  }
  venta_mensual: { mes: string; venta: number }[]
  productos_habituales: { producto: string; unidades: number; venta: number; ultima_compra?: string | null }[]
  productos_abandonados?: { producto: string; ultima_compra?: string }[]
  categorias: { categoria: string; venta: number }[]
  oportunidades: { producto_recomendado: string; motivo: string; prioridad?: string }[]
  productos_sugeridos?: { producto: string; motivo: string; prioridad: string }[]
}> {
  const qs = commercialAnalyticsQs({
    date_from: params.date_from,
    date_to: params.date_to,
    document_type: params.document_type,
  })
  qs.set("client_id", String(clientId))
  const res = await fetch(`${API_URL}/analytics/commercial/client-profile?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) throw new Error("Error al cargar ficha cliente")
  return res.json()
}

export async function getCommercialSellerProfile(
  sellerName: string,
  params: Pick<
    CommercialAnalyticsParams,
    "date_from" | "date_to" | "compare_date_from" | "compare_date_to" | "document_type" | "signal"
  >,
): Promise<{
  seller: {
    seller_name: string
    seller_id: number | null
    commercial_score?: number
    score_status?: string
    score_status_label?: string
    score_explanation: { positives: string[]; negatives: string[]; stars: number; status_label: string }
    venta_actual: number
    venta_anterior: number
    variacion_pct: number
    clientes_unicos: number
    clientes_perdidos: number
    clientes_recuperados: number
    clientes_nuevos: number
    ticket_promedio: number
    ranking_posicion: number | null
    ranking_total: number
  }
  forecast_personal: { seller_name: string; aporte_necesario: number } | null
  forecast_equipo: { meta: number; proyeccion: number; cumplimiento_pct: number; faltan: number }
  comunas: { comuna: string; clientes: number; venta: number }[]
  productos_fuertes: { producto: string; venta: number; unidades?: number }[]
  productos_debiles: { producto: string; brecha?: number; clientes_empresa?: number }[]
  clientes_recuperados: { client_id: number; client_name: string; seller_name?: string; status?: string }[]
  clientes_perdidos: { client_id: number; client_name: string; dias_sin_comprar?: number }[]
  evolucion_mensual: { mes: string; venta: number; clientes: number; ticket_promedio: number }[]
  acciones_sugeridas: string[]
  ia_narrativas: { seller_name: string | null; parrafos: string[]; monto_estimado: number | null }[]
}> {
  const qs = commercialAnalyticsQs({
    date_from: params.date_from,
    date_to: params.date_to,
    compare_date_from: params.compare_date_from,
    compare_date_to: params.compare_date_to,
    document_type: params.document_type,
  })
  qs.set("seller_name", sellerName)
  const res = await fetch(`${API_URL}/analytics/commercial/seller-profile?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) throw new Error("Error al cargar ficha vendedor")
  return res.json()
}

export type CommercialMapPoint = {
  client_id: number
  lat: number
  lng: number
  vendedor: string | null
  nombre: string | null
  score: number
  estado: string
  prioridad: string
  potencial: number
  ticket_promedio: number
  frecuencia: number
  ultima_compra: string | null
  cliente_vip: boolean
  purchase_probability: number
  segmento: string | null
  comuna: string | null
}

export async function getCommercialMap(
  params: CommercialAnalyticsParams & { limit?: number },
): Promise<{ items: CommercialMapPoint[]; total: number; with_georef: number; period: { from: string; to: string } }> {
  const qs = commercialAnalyticsQs(params)
  if (params.limit != null) qs.set("limit", String(params.limit))
  const res = await fetch(`${API_URL}/analytics/commercial/commercial-map?${qs}`, {
    headers: getAuthHeaders(),
    signal: params.signal,
  })
  if (!res.ok) throw new Error("Error al cargar mapa comercial")
  return res.json()
}

export async function postCommercialSimulator(body: {
  scenario: string
  seller?: string
  pct_recuperacion?: number
  ticket_uplift_pct?: number
  cross_clients?: number
  date_from: string
  date_to: string
  compare_date_from?: string
  compare_date_to?: string
  document_type?: string
}): Promise<{
  scenario: string
  venta_periodo_actual: number
  proyeccion_base: number
  incremento_esperado: number
  venta_proyectada: number
  impacto_por_vendedor: { seller_name: string; incremento: number }[]
  nota: string
}> {
  const qs = new URLSearchParams({ company_id: "3", office_id: "1" })
  const res = await fetch(`${API_URL}/analytics/commercial/simulator?${qs}`, {
    method: "POST",
    headers: { ...getAuthHeaders(), "Content-Type": "application/json" },
    body: JSON.stringify(body),
  })
  if (!res.ok) throw new Error("Error en simulador comercial")
  return res.json()
}

export type ClientLocationPendingItem = {
  id: number
  client_id: number
  customer_key?: string
  dispatch_plan_id: number
  proposed_lat: number
  proposed_lng: number
  accuracy_m?: number | null
  previous_lat?: number | null
  previous_lng?: number | null
  previous_source?: string | null
  distance_from_previous_m?: number | null
  proposed_by_user_id: number
  captured_at?: string | null
  created_at?: string | null
  facade_url?: string | null
  facade_object_key?: string | null
}

export async function getClientLocationsPending(
  limit = 100,
): Promise<{ items: ClientLocationPendingItem[]; tables_ready?: boolean; message_es?: string }> {
  const res = await fetch(
    `${API_URL}/distribuidora/client-locations/pending?limit=${limit}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al listar ubicaciones"))
  return res.json()
}

export async function reviewClientLocationProposal(
  proposalId: number,
  body: { approve: boolean; note?: string },
): Promise<{ message_es?: string }> {
  const res = await fetch(
    `${API_URL}/distribuidora/client-locations/proposals/${proposalId}/review`,
    {
      method: "POST",
      headers: { ...getAuthHeaders(), "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al revisar propuesta"))
  return res.json()
}

export async function getClientLocationHistory(
  clientId: number,
): Promise<{ items: unknown[]; verified?: unknown; pending?: unknown }> {
  const res = await fetch(
    `${API_URL}/distribuidora/client-locations/clients/${clientId}/history`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al cargar historial"))
  return res.json()
}

export type DeliveryVisitErpItem = {
  id: number
  company_id: number
  dispatch_plan_id: number
  customer_key: string
  client_id?: number | null
  driver_user_id: number
  status: string
  result_reason?: string | null
  result_note?: string | null
  started_at_local?: string | null
  ended_at_local?: string | null
  declared_collected?: number
  pending_balance_sum?: number
  closure_review_status?: string | null
  evidence_count?: number
  conformity_status?: string | null
  delivered_units?: number
  pending_units?: number
  document_count?: number
}

export async function getDeliveryVisitsErp(
  limit = 100,
): Promise<{
  items: DeliveryVisitErpItem[]
  tables_ready?: boolean
  summary?: Record<string, number>
  message_es?: string
  note_es?: string
}> {
  const res = await fetch(
    `${API_URL}/distribuidora/delivery-visits?limit=${limit}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al listar visitas"))
  return res.json()
}

export type DeliveryVisitErpMediaItem = {
  id?: number
  kind: string
  evidence_kind?: string
  label_es?: string
  validation_status?: string | null
  upload_confirmed?: boolean
  exception_note?: string | null
  captured_at?: string | null
  has_gps?: boolean
  url?: string | null
  expires_in_sec?: number | null
  note_es?: string
  photo_id?: number
}

export type DeliveryVisitErpDetail = {
  visit: DeliveryVisitErpItem
  facade_photo?: DeliveryVisitErpMediaItem | null
  incident_evidence?: DeliveryVisitErpMediaItem[]
  conformity?: {
    refused?: boolean
    refuse_reason?: string | null
    receptor_name?: string | null
    signature_url?: string | null
    expires_in_sec?: number | null
    valid?: boolean
  } | null
  note_es?: string
}

export async function getDeliveryVisitErpDetail(
  visitId: number,
): Promise<DeliveryVisitErpDetail> {
  const res = await fetch(
    `${API_URL}/distribuidora/delivery-visits/${visitId}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al cargar detalle"))
  return res.json()
}

/** Seguimiento de entregas (ERP Distribuidora) — solo lectura. */

export type SeguimientoKpis = {
  planned_clients?: number
  managed_clients?: number
  completed?: number
  partial?: number
  closed_store?: number
  other_not_delivered?: number
  not_delivered_total?: number
  pending_clients?: number
  pending_gps_review?: number
  progress_percent?: number
  first_delivery_at_local?: string | null
  last_delivery_at_local?: string | null
}

export type SeguimientoDriverRow = {
  dispatch_plan_id: number
  planning_code?: string
  route_name?: string | null
  driver_user_id?: number | null
  driver_name?: string | null
  vehicle_label?: string | null
  truck_plate?: string | null
  clients_total?: number
  delivered?: number
  partial?: number
  not_delivered?: number
  closed_store?: number
  other_not_delivered?: number
  pending?: number
  pending_gps_review?: number
  progress_percent?: number
  first_delivery_at_local?: string | null
  last_delivery_at_local?: string | null
  last_management_at_local?: string | null
}

export type SeguimientoActivityItem = {
  visit_id?: number | null
  dispatch_plan_id?: number
  customer_key: string
  planning_code?: string
  driver_name?: string | null
  commercial_name?: string
  result_status?: string
  result_reason?: string | null
  result_reason_es?: string | null
  observation?: string | null
  managed_at_local?: string | null
  synced_at_local?: string | null
  device_capture?: boolean
  requires_review?: boolean
  closure_review_status?: string | null
  evidence_count?: number
  evidence_thumbnail?: {
    url?: string | null
    expires_in_sec?: number
    evidence_id?: number
    captured_at_local?: string | null
    has_gps?: boolean
  } | null
}

export type SeguimientoDashboard = {
  tables_ready?: boolean
  date: string
  timezone?: string
  panel_updated_at_local?: string
  panel_updated_at_full_local?: string
  auto_refresh_sec?: number
  kpis: SeguimientoKpis
  by_driver: SeguimientoDriverRow[]
  recent_activity?: SeguimientoActivityItem[]
  recent_incidents?: SeguimientoActivityItem[]
  evidence_policy?: { required_for_reasons?: string[]; note_es?: string }
  note_es?: string
  message_es?: string
}

export async function getSeguimientoEntregasDashboard(params: {
  date?: string
  driver_user_id?: number
  plan_id?: number
  status?: string
  client_q?: string
}): Promise<SeguimientoDashboard> {
  const qs = new URLSearchParams()
  if (params.date) qs.set("date", params.date)
  if (params.driver_user_id != null) qs.set("driver_user_id", String(params.driver_user_id))
  if (params.plan_id != null) qs.set("plan_id", String(params.plan_id))
  if (params.status) qs.set("status", params.status)
  if (params.client_q) qs.set("client_q", params.client_q)
  const res = await fetch(
    `${API_URL}/distribuidora/seguimiento-entregas/dashboard?${qs.toString()}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al cargar seguimiento"))
  return res.json()
}

export type SeguimientoProductRow = {
  id?: number
  source_detail_id?: number | null
  document_result_id?: number | null
  variant_id?: number | null
  sku_code?: string | null
  barcode?: string | null
  commercial_name?: string | null
  product_name?: string | null
  product_type?: string | null
  variant_name?: string | null
  presentation?: string | null
  units_per_box?: number | null
  sale_type?: string | null
  label_es?: string | null
  planned_units?: number | null
  delivered_units?: number | null
  undelivered_units?: number | null
  undelivered_reason?: string | null
}

export type SeguimientoClientRow = {
  customer_key: string
  route_order?: number | null
  commercial_name?: string
  document_count?: number
  documents?: Array<{
    id?: number
    document_type?: string
    document_number?: string | number
    result_status?: string
    products?: SeguimientoProductRow[]
  }>
  products?: SeguimientoProductRow[]
  result_status?: string
  result_reason?: string | null
  result_reason_es?: string | null
  observation?: string | null
  managed_at_local?: string | null
  managed_at_source?: string | null
  synced_at_local?: string | null
  device_capture?: boolean
  payment_declared?: string | null
  closure_review_status?: string | null
  requires_review?: boolean
  gps_status_es?: string | null
  sync_confirmed?: boolean
  visit_id?: number | null
  evidence_count?: number
  evidence_required?: boolean
  evidence_label_es?: string
}

export async function getSeguimientoPlanClientes(
  planId: number,
  params?: { status?: string; client_q?: string },
): Promise<{
  plan: {
    id: number
    planning_code?: string
    planning_date?: string
    route_name?: string | null
    driver_name?: string | null
    vehicle_label?: string | null
  }
  clients: SeguimientoClientRow[]
  count?: number
  note_es?: string
}> {
  const qs = new URLSearchParams()
  if (params?.status) qs.set("status", params.status)
  if (params?.client_q) qs.set("client_q", params.client_q)
  const q = qs.toString()
  const res = await fetch(
    `${API_URL}/distribuidora/seguimiento-entregas/planes/${planId}/clientes${q ? `?${q}` : ""}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al cargar clientes"))
  return res.json()
}

export async function getSeguimientoVisitDetail(
  visitId: number,
): Promise<DeliveryVisitErpDetail & { has_photographic_evidence?: boolean; evidence_empty_label_es?: string }> {
  const res = await fetch(
    `${API_URL}/distribuidora/seguimiento-entregas/visitas/${visitId}`,
    { headers: getAuthHeaders() },
  )
  if (!res.ok) throw new Error(await res.text().catch(() => "Error al cargar visita"))
  return res.json()
}
