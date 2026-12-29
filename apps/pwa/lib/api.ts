import {
  authHeaders,
  clearSession,
  isUnauthorized,
  jsonAuthHeaders,
  type AuthMe,
} from "./auth"
import { multipartAuthHeaders } from "./multipart-headers"
import { contactPayload, type QueuedContact } from "./contact-phone"
import { getApiBase } from "./api-base"
import { CONNECT_ERROR_ES } from "./api-proxy-target"

export class ApiError extends Error {
  status: number
  code: string | null
  constructor(status: number, message: string, code: string | null = null) {
    super(message)
    this.status = status
    this.code = code
  }
}

type ParsedApiError = { message: string; code: string | null }

async function parseError(res: Response): Promise<ParsedApiError> {
  const raw = await res.text().catch(() => "")
  try {
    const j = JSON.parse(raw) as { detail?: unknown }
    const d = j.detail
    if (typeof d === "string") return { message: d, code: null }
    if (d && typeof d === "object" && !Array.isArray(d)) {
      const obj = d as { message?: string; message_es?: string; code?: string }
      const message = String(obj.message || obj.message_es || raw)
      const code = typeof obj.code === "string" ? obj.code : null
      return { message, code }
    }
  } catch {
    /* raw */
  }
  if (res.status === 502 || res.status === 503 || res.status === 504) {
    return { message: CONNECT_ERROR_ES, code: null }
  }
  return { message: raw.slice(0, 240) || `Error ${res.status}`, code: null }
}

function networkErrorMessage(_err: unknown): string {
  return CONNECT_ERROR_ES
}

/** Safari iOS en modo avión a veces no rechaza fetch; abort evita spinners eternos. */
const FETCH_TIMEOUT_MS = 8000

async function fetchOnce(url: string, init?: RequestInit): Promise<Response> {
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS)
  const upstream = init?.signal
  const onAbort = () => controller.abort()
  if (upstream) {
    if (upstream.aborted) controller.abort()
    else upstream.addEventListener("abort", onAbort, { once: true })
  }
  try {
    return await fetch(url, { ...init, signal: controller.signal })
  } catch (err) {
    throw new ApiError(503, networkErrorMessage(err))
  } finally {
    clearTimeout(timer)
    if (upstream) upstream.removeEventListener("abort", onAbort)
  }
}

export async function apiFetch<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetchOnce(`${getApiBase()}${path}`, {
    ...init,
    headers: { ...jsonAuthHeaders(), ...(init?.headers || {}) },
  })
  if (isUnauthorized(res.status)) {
    clearSession()
    if (typeof window !== "undefined") {
      window.location.href = "/login?expired=1"
    }
    throw new ApiError(401, "Sesión expirada")
  }
  if (!res.ok) {
    const parsed = await parseError(res)
    throw new ApiError(res.status, parsed.message, parsed.code)
  }
  return res.json() as Promise<T>
}

export type LoginResponse = {
  token: string
  email: string
  role?: string
  id: number
}

export async function login(email: string, password: string): Promise<LoginResponse> {
  const res = await fetchOnce(`${getApiBase()}/login`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ email, password }),
  })
  if (!res.ok) {
    const parsed = await parseError(res)
    throw new ApiError(res.status, parsed.message, parsed.code)
  }
  return res.json()
}

export async function fetchMe(): Promise<AuthMe> {
  return apiFetch<AuthMe>("/auth/me")
}

export type DriverDespacho = {
  departure?: { version: number | null; assistant_count: number | null; helpers: string[]; alerts: string[] } | null
  id: number
  planning_code?: string | null
  planning_name?: string | null
  planning_date?: string | null
  truck_id?: number | null
  truck_name?: string | null
  truck_plate?: string | null
  route_name?: string | null
  status?: string | null
  driver_user_id?: number | null
  driver_name?: string | null
  confirmed_at?: string | null
  order_count?: number | null
  client_count?: number | null
  /** Facturas confirmadas del picking (dedup). */
  document_count?: number | null
  /** Σ document_total c/IVA; null si no hay facturas. */
  amount_total?: number | null
  amounts_basis?: string | null
}

export type LoadGroupRef = {
  load_batch_id?: number | null
  name?: string | null
  sort_order?: number | null
}

export type DriverClientCard = {
  document_numbers?: string[]
  oc_numbers?: string[]
  latitude?: number | null
  longitude?: number | null
  customer_key: string
  client_id?: number | null
  client_name?: string | null
  fantasy_name?: string | null
  city?: string | null
  address?: string | null
  /** Observación operativa del cliente (p. ej. horario). */
  observations?: string | null
  document_count: number
  units_total: number
  /** Suma document_total (c/impuestos) sin duplicar folios; null si no hay montos. */
  amount_total?: number | null
  load_groups: LoadGroupRef[]
  has_coordinates: boolean
  route_order?: number | null
  visit_id?: number | null
  visit_status?: string | null
  result_reason?: string | null
  attention_status?: string | null
  attention_label_es?: string | null
  semaphore_color?: string | null
  semaphore_code?: string | null
  closure_review_status?: string | null
  admin_review_pending?: boolean
}

export type DriverProduct = {
  description: string
  commercial_name?: string
  name_short?: string
  category_name?: string | null
  product_name?: string | null
  variant_name?: string | null
  producto?: string
  variante?: string
  product_id?: number | null
  variant_id?: number | null
  sku_code?: number | null
  codigo_barras?: string | null
  barcode?: string | null
  unidades?: number | null
  cajas_equivalentes?: number | null
  units_per_box?: number | null
  sin_unidad_caja?: boolean
  equivalence_status?: "verified" | "pending_validation" | string
  equivalence_label?: string | null
  load_group?: LoadGroupRef | null
  source_detail_id?: number | null
  line_number?: number | null
}

export type DriverDocument = {
  related_document_id?: number | null
  document_number?: number | null
  document_type?: string | null
  document_total?: number | null
  oc_document_id?: number | null
  oc_number?: number | null
  payment_method?: string | null
  seller_name?: string | null
  units?: number | null
  load_group?: LoadGroupRef | null
  products: DriverProduct[]
  product_count: number
  line_identity?: "reliable" | "ambiguous_display_only" | "empty" | string
  quantities_registrable?: boolean
  group_assignment_conflict?: {
    code: string
    message_es: string
    oc_document_id?: number
    load_batch_ids?: number[]
  } | null
}

export type DriverMapMarker = {
  customer_key: string
  client_id?: number | null
  client_name?: string | null
  address?: string | null
  city?: string | null
  observations?: string | null
  route_order?: number | null
  has_coordinates?: boolean
  latitude: number
  longitude: number
  coordinates_source?: string | null
  document_count: number
  units_total: number
  amount_total?: number | null
  visit_id?: number | null
  visit_status?: string | null
  result_reason?: string | null
  attention_status?: string | null
  attention_label_es?: string | null
  semaphore_color?: string | null
  semaphore_code?: string | null
  closure_review_status?: string | null
  load_groups: LoadGroupRef[]
  distance_m?: number | null
  navigation?: {
    google_maps_url?: string
    geo_uri?: string
  }
  location_note_es?: string | null
}

/** Cliente del plan sin coordenadas (no es marcador de mapa). */
export type DriverMapClientNoGps = {
  customer_key: string
  client_id?: number | null
  client_name?: string | null
  address?: string | null
  city?: string | null
  observations?: string | null
  route_order?: number | null
  has_coordinates?: boolean
  document_count: number
  units_total?: number
  amount_total?: number | null
  visit_id?: number | null
  visit_status?: string | null
  result_reason?: string | null
  attention_status?: string | null
  attention_label_es?: string | null
  semaphore_color?: string | null
  semaphore_code?: string | null
  closure_review_status?: string | null
  location_note_es?: string | null
}

export async function listMyDespachos(): Promise<{
  items: DriverDespacho[]
  count: number
  driver_user_id: number
}> {
  return apiFetch("/distribuidora/pwa/driver/despachos")
}

export type RouteProgressNext = {
  customer_key: string
  client_id?: number | null
  client_name?: string | null
  address?: string | null
  city?: string | null
  route_order?: number | null
  has_coordinates?: boolean
  latitude?: number | null
  longitude?: number | null
  distance_m?: number | null
  attention_status?: string | null
  semaphore_color?: string | null
  document_count?: number
  amount_total?: number | null
  suggestion_reason?: "nearest" | "route_order" | string
  suggestion_reason_es?: string
  distance_basis?: string | null
}

export type RouteProgress = {
  total_clients: number
  managed_clients: number
  remaining_clients: number
  percent: number
  by_result: {
    completed: number
    partial: number
    not_delivered: number
    pending: number
    in_progress: number
    pending_review: number
  }
  next_customer?: RouteProgressNext | null
  inconsistencies?: string[]
  formula_es?: string
}

export async function getMyDespacho(planId: number): Promise<{
  plan: DriverDespacho
  progress?: RouteProgress | null
  driver_user_id: number
  read_only: boolean
  nav?: { mapa?: boolean; clientes?: boolean; ficha?: boolean; note_es?: string }
  nav_placeholders?: { mapa?: boolean; clientes?: boolean; note_es?: string }
}> {
  return apiFetch(`/distribuidora/pwa/driver/despachos/${planId}`)
}

export async function getMyDespachoProgress(
  planId: number,
  origin?: { lat: number; lng: number } | null,
): Promise<{
  dispatch_plan_id: number
  progress: RouteProgress
  summary?: Record<string, unknown>
  picking_ready?: boolean
}> {
  const qs =
    origin && Number.isFinite(origin.lat) && Number.isFinite(origin.lng)
      ? `?origin_lat=${encodeURIComponent(String(origin.lat))}&origin_lng=${encodeURIComponent(String(origin.lng))}`
      : ""
  return apiFetch(`/distribuidora/pwa/driver/despachos/${planId}/progreso${qs}`)
}

export async function listMyClientes(
  planId: number,
  q?: string,
): Promise<{
  items: DriverClientCard[]
  count: number
  summary?: {
    clients?: number
    documents?: number
    with_coordinates?: number
    without_coordinates?: number
  }
  picking_ready?: boolean
  picking_reason?: string | null
  picking_id?: number | null
  picking_version?: number | string | null
}> {
  const qs = q?.trim() ? `?q=${encodeURIComponent(q.trim())}` : ""
  return apiFetch(`/distribuidora/pwa/driver/despachos/${planId}/clientes${qs}`)
}

export async function getMyCliente(
  planId: number,
  customerKey: string,
): Promise<{
  customer_key: string
  client: {
    customer_key: string
    client_id?: number | null
    client_name?: string | null
    fantasy_name?: string | null
    rut?: string | null
    seller_name?: string | null
    sellers?: string[]
    address?: string | null
    city?: string | null
    phone?: string | null
    observations?: string | null
    latitude?: number | null
    longitude?: number | null
    has_coordinates?: boolean
    coordinates_source?: string | null
    route_order?: number | null
    load_groups?: LoadGroupRef[]
    facade_photo?: string | null
    facade_photo_placeholder?: boolean
    location_registration?: {
      status?: string
      label_es?: string
      can_register?: boolean
      pending_proposal_id?: number | null
      verified?: boolean
      previous_lat?: number | null
      previous_lng?: number | null
      proposed_lat?: number | null
      proposed_lng?: number | null
    }
    facade?: {
      has_photo?: boolean
      photo_id?: number | null
      status?: string | null
      url?: string | null
      is_current_approved?: boolean
    }
  }
  p3?: {
    tables_ready?: boolean
    r2?: { configured?: boolean; note_es?: string | null }
    gps_warn_accuracy_m?: number
  }
  navigation?: {
    available: boolean
    destination_latitude?: number
    destination_longitude?: number
    destination_label?: string | null
    google_maps_url?: string
    google_maps_place_url?: string
    google_maps_directions_url?: string
    likely_no_road_route?: boolean
    warning_es?: string | null
    note_es?: string
    geo_uri?: string
  }
  documents: DriverDocument[]
  document_count: number
  units_total: number
  amount_total?: number | null
  p4?: {
    tables_ready?: boolean
    mode?: string
    note_es?: string
  }
  active_visit?: DeliveryVisit | null
  latest_visit?: DeliveryVisit | null
  last_closed_visit?: DeliveryVisit | null
  capabilities?: {
    start_delivery_visit?: boolean
    resume_active_visit?: boolean
    create_new_visit_after_close?: boolean
    admin_review_pending?: boolean
    operational_visit_id?: number | null
    mode?: string
    note_es?: string | null
  }
}> {
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/clientes/${encodeURIComponent(customerKey)}`,
  )
}

export type DeliveryVisit = {
  id: number
  company_id: number
  dispatch_plan_id: number
  customer_key: string
  client_id?: number | null
  driver_user_id: number
  status: string
  result_reason?: string | null
  result_note?: string | null
  /** Observaciones de entrega del chofer (persistidas en result_note). */
  delivery_observations?: string | null
  started_at?: string | null
  started_at_local?: string | null
  ended_at?: string | null
  ended_at_local?: string | null
  start_gps?: {
    lat?: number | null
    lng?: number | null
    accuracy_m?: number | null
    captured_at?: string | null
    source?: string | null
  }
  gps_exception_code?: string | null
  gps_exception_note?: string | null
  closure_review_status?: string | null
  version: number
}

export async function startDeliveryVisit(
  planId: number,
  customerKey: string,
  body: {
    latitude?: number | null
    longitude?: number | null
    accuracy_m?: number | null
    gps_captured_at?: string
    gps_source?: string
    gps_exception_code?: string
    gps_exception_note?: string
    idempotency_key?: string
  },
): Promise<{
  visit: DeliveryVisit
  created: boolean
  resumed: boolean
  idempotent_replay?: boolean
  mode?: string
  ui_status_es?: string
  note_es?: string
}> {
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/clientes/${encodeURIComponent(customerKey)}/visitas/start`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  )
}

export async function finalizeDeliveryVisit(
  planId: number,
  visitId: number,
  body: {
    expected_version: number
    status: string
    result_reason?: string | null
    result_note?: string | null
    delivery_observations?: string | null
    latitude?: number | null
    longitude?: number | null
    accuracy_m?: number | null
    gps_captured_at?: string
    gps_source?: string
    gps_exception_code?: string
    gps_exception_note?: string
  },
): Promise<{
  visit: DeliveryVisit
  finalized: boolean
  idempotent_replay?: boolean
  persisted?: boolean
  closure_review_status?: string
  mode?: string
  note_es?: string
}> {
  const payload = {
    ...body,
    result_note: body.delivery_observations ?? body.result_note ?? null,
    delivery_observations: body.delivery_observations ?? body.result_note ?? null,
  }
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}/finalize`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    },
  )
}

export async function confirmVisitDocumentDelivery(
  planId: number,
  visitId: number,
  body: {
    related_document_id: number
    mode: "full" | "partial_review" | "partial" | "none"
    oc_document_id?: number | null
    document_number?: number | null
    document_type?: string | null
    document_total?: number | null
    notes?: string | null
    expected_version?: number | null
    difference_lines?: Array<{
      source_detail_id: number
      delivered_units?: number | null
      undelivered_reason?: string | null
      undelivered_note?: string | null
    }>
    rest_delivered_confirmed?: boolean
  },
): Promise<Record<string, unknown>> {
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}/documentos/confirmar`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  )
}

export async function saveVisitDocumentLines(
  planId: number,
  visitId: number,
  body: {
    related_document_id: number
    oc_document_id?: number | null
    document_number?: number | null
    document_type?: string | null
    document_total?: number | null
    result_status: string
    notes?: string | null
    /** Control de concurrencia P4.1+; omitir solo en clientes legacy. */
    expected_version?: number | null
    lines: Array<{
      source_detail_id: number
      line_number?: number | null
      variant_id?: number | null
      sku_code?: string | null
      product_name?: string | null
      planned_units: number
      delivered_units: number
      undelivered_reason?: string | null
      undelivered_note?: string | null
    }>
  },
): Promise<Record<string, unknown>> {
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}/documentos`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  )
}

export async function declareVisitCollection(
  planId: number,
  visitId: number,
  body: {
    document_result_id?: number | null
    method: string
    document_amount?: number | null
    declared_amount?: number | null
    note?: string | null
  },
): Promise<Record<string, unknown>> {
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}/cobranza`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  )
}

export async function declareVisitCollectionMixed(
  planId: number,
  visitId: number,
  body: {
    document_result_id: number
    document_amount?: number | null
    payments: Array<{
      method: string
      declared_amount?: number | null
      note?: string | null
    }>
  },
): Promise<Record<string, unknown>> {
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}/cobranza/mixta`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  )
}

/** Operativa 2.0: forma de pago sin montos. */
export async function declareVisitPaymentMethod(
  planId: number,
  visitId: number,
  body: {
    document_result_id: number
    method: string
    document_amount?: number | null
    note?: string | null
  },
): Promise<Record<string, unknown>> {
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}/forma-pago`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  )
}

export type WhatsappReportResponse = {
  report_text: string
  snapshot_id?: number
  template_key?: string
  header?: string
  demo?: boolean
  share: {
    whatsapp_url: string
    delivery_claimed: boolean
    note_es?: string
    auto_send?: boolean
    states?: {
      report_generated?: boolean
      share_requested?: boolean
      delivery_verified?: boolean
    }
  }
  persisted?: boolean
  omitted?: string[]
}

export async function generateVisitWhatsappReport(
  planId: number,
  visitId: number,
  body?: { client_name?: string; planning_code?: string; driver_name?: string },
): Promise<WhatsappReportResponse> {
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}/reporte-whatsapp`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    },
  )
}

export async function getVisitDetail(
  planId: number,
  visitId: number,
): Promise<{
  visit: DeliveryVisit
  documents: Array<Record<string, unknown>>
  lines: Array<Record<string, unknown>>
  collections: Array<Record<string, unknown>>
  evidence: Array<Record<string, unknown>>
  conformity: Record<string, unknown> | null
}> {
  return apiFetch(`/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}`)
}

export async function uploadVisitEvidence(
  planId: number,
  visitId: number,
  file: Blob,
  opts: {
    evidence_kind: string
    latitude?: number | null
    longitude?: number | null
    accuracy_m?: number | null
    gps_captured_at?: string | null
    proximity_exception_code?: string | null
    proximity_exception_note?: string | null
    idempotency_key?: string
  },
): Promise<Record<string, unknown>> {
  const fd = new FormData()
  fd.append("file", file, "evidencia.jpg")
  fd.append("evidence_kind", opts.evidence_kind)
  if (opts.latitude != null) fd.append("latitude", String(opts.latitude))
  if (opts.longitude != null) fd.append("longitude", String(opts.longitude))
  if (opts.accuracy_m != null) fd.append("accuracy_m", String(opts.accuracy_m))
  if (opts.gps_captured_at) fd.append("gps_captured_at", opts.gps_captured_at)
  if (opts.proximity_exception_code) {
    fd.append("proximity_exception_code", opts.proximity_exception_code)
  }
  if (opts.proximity_exception_note) {
    fd.append("proximity_exception_note", opts.proximity_exception_note)
  }
  if (opts.idempotency_key) fd.append("idempotency_key", opts.idempotency_key)
  const res = await fetchOnce(
    `${getApiBase()}/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}/evidencia`,
    {
      method: "POST",
      headers: multipartAuthHeaders(authHeaders()),
      body: fd,
    },
  )
  if (isUnauthorized(res.status)) {
    clearSession()
    if (typeof window !== "undefined") window.location.href = "/login?expired=1"
    throw new ApiError(401, "Sesión expirada")
  }
  if (!res.ok) {
    const parsed = await parseError(res)
    throw new ApiError(res.status, parsed.message, parsed.code)
  }
  return res.json()
}

export async function registerVisitEvidenceException(
  planId: number,
  visitId: number,
  body: {
    evidence_kind: string
    exception_note: string
    latitude?: number | null
    longitude?: number | null
  },
): Promise<Record<string, unknown>> {
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}/evidencia/excepcion`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  )
}

export async function submitVisitConformity(
  planId: number,
  visitId: number,
  opts: {
    receptor_name: string
    refused?: boolean
    refuse_reason?: string
    latitude?: number | null
    longitude?: number | null
    accuracy_m?: number | null
    signatureBlob?: Blob | null
  },
): Promise<Record<string, unknown>> {
  const name = String(opts.receptor_name || "").trim()
  const fd = new FormData()
  fd.append("receptor_name", name)
  fd.append("refused", opts.refused ? "true" : "false")
  if (opts.refuse_reason) fd.append("refuse_reason", opts.refuse_reason)
  if (opts.latitude != null) fd.append("latitude", String(opts.latitude))
  if (opts.longitude != null) fd.append("longitude", String(opts.longitude))
  if (opts.accuracy_m != null) fd.append("accuracy_m", String(opts.accuracy_m))
  if (opts.signatureBlob) fd.append("signature", opts.signatureBlob, "firma.jpg")
  const headers = multipartAuthHeaders(authHeaders())
  // Diagnóstico seguro: sin nombre real ni JWT.
  if (typeof console !== "undefined" && console.info) {
    console.info("[pwa:conformidad]", {
      endpoint: "conformidad",
      name_present: name.length > 0,
      name_len: name.length,
      refused: Boolean(opts.refused),
      has_signature: Boolean(opts.signatureBlob),
      content_type_forced: Boolean(
        headers["Content-Type"] || headers["content-type"],
      ),
    })
  }
  const res = await fetchOnce(
    `${getApiBase()}/distribuidora/pwa/driver/despachos/${planId}/visitas/${visitId}/conformidad`,
    { method: "POST", headers, body: fd },
  )
  if (isUnauthorized(res.status)) {
    clearSession()
    if (typeof window !== "undefined") window.location.href = "/login?expired=1"
    throw new ApiError(401, "Sesión expirada")
  }
  if (!res.ok) {
    if (typeof console !== "undefined" && console.info) {
      console.info("[pwa:conformidad]", {
        http_status: res.status,
        error_kind: "http",
        name_present: name.length > 0,
        name_len: name.length,
      })
    }
    const parsed = await parseError(res)
    throw new ApiError(res.status, parsed.message, parsed.code)
  }
  return res.json()
}

export async function listDemoWhatsappReports(): Promise<{
  demo: boolean
  writes_production: boolean
  count: number
  note_es?: string
  scenarios: Array<{
    scenario_key: string
    title_es: string
    report_text: string
    header?: string
    template_key?: string
    demo?: boolean
    share: WhatsappReportResponse["share"]
    writes_production?: boolean
  }>
}> {
  return apiFetch(`/distribuidora/pwa/driver/reportes-whatsapp/demo`)
}

export async function proposeClientLocation(
  planId: number,
  customerKey: string,
  body: {
    latitude: number
    longitude: number
    accuracy_m?: number | null
    captured_at?: string
    confirm_low_accuracy?: boolean
    confirm_significant_move?: boolean
    facade_photo_id?: number | null
    idempotency_key?: string
  },
): Promise<Record<string, unknown>> {
  return apiFetch(
    `/distribuidora/pwa/driver/despachos/${planId}/clientes/${encodeURIComponent(customerKey)}/ubicacion`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  )
}

export async function uploadFacadePhoto(
  planId: number,
  customerKey: string,
  file: Blob,
  opts?: { idempotency_key?: string; contentType?: string },
): Promise<Record<string, unknown>> {
  const fd = new FormData()
  const type = opts?.contentType || (file.type || "image/jpeg")
  fd.append("file", file, "fachada.jpg")
  if (opts?.idempotency_key) fd.append("idempotency_key", opts.idempotency_key)
  const res = await fetchOnce(
    `${getApiBase()}/distribuidora/pwa/driver/despachos/${planId}/clientes/${encodeURIComponent(customerKey)}/foto-fachada`,
    {
      method: "POST",
      headers: multipartAuthHeaders(authHeaders()),
      body: fd,
    },
  )
  if (isUnauthorized(res.status)) {
    clearSession()
    if (typeof window !== "undefined") window.location.href = "/login?expired=1"
    throw new ApiError(401, "Sesión expirada")
  }
  if (!res.ok) {
    const parsed = await parseError(res)
    throw new ApiError(res.status, parsed.message, parsed.code)
  }
  return res.json()
}

export type DriverRoad = {
  type: "LineString"
  coordinates: [number, number][]
  coverage: "partial" | "full" | null
}

export async function getMyMapa(
  planId: number,
  origin?: { lat: number; lng: number },
): Promise<{
  markers: DriverMapMarker[]
  route_geometry?: DriverRoad | null
  without_gps?: DriverMapClientNoGps[]
  count: number
  summary: {
    clients: number
    with_coordinates: number
    without_coordinates: number
  }
  empty_state?: { code?: string; message_es?: string } | null
  map_empty_state?: { code?: string; message_es?: string } | null
  device_location?: {
    requested?: boolean
    latitude?: number | null
    longitude?: number | null
    tracking_persistent?: boolean
    note_es?: string
  }
}> {
  const qs =
    origin != null
      ? `?origin_lat=${encodeURIComponent(String(origin.lat))}&origin_lng=${encodeURIComponent(String(origin.lng))}`
      : ""
  return apiFetch(`/distribuidora/pwa/driver/despachos/${planId}/mapa${qs}`)
}


export type SalesAgendaClient = {
  client_bsale_id: number
  position: number
  display_name: string
  address: string | null
  city: string | null
  phone: string | null
  observations: string | null
  latitude: number | null
  longitude: number | null
  attention_type: "terreno" | "telefonico"
  attention?: {note?:string;reason?:string;channel:"terreno"|"telefonico";status:SalesAttentionStatus;recorded_at:string}|null
}
export type SalesAttentionStatus="done"|"not_done"
export type SalesAttentionProgress={visited:number;not_visited:number;contacted:number;not_contacted:number;pending:number}
export type SalesToday = {
  date: string
  seller: {code: string; name: string} | null
  journey: {id: number; started_at: string} | null
  items: SalesAgendaClient[]
  planned: number
  legacy_activity: boolean
  can_start: boolean
  notes_enabled?:boolean
  attention_enabled?:boolean
  attention_progress?:SalesAttentionProgress|null
}
export function getSalesToday(signal?: AbortSignal) {
  return apiFetch<SalesToday>("/distribuidora/pwa/sales/today", { cache: "no-store", signal })
}
export function startSalesToday(expectedDate: string) {
  return apiFetch<SalesToday>("/distribuidora/pwa/sales/start", { method: "POST", body: JSON.stringify({expected_date: expectedDate}), cache: "no-store" })
}

export function markSalesAttention(journeyId:number,clientId:number,date:string,status:SalesAttentionStatus,expected:SalesAttentionStatus|null,details?:{reason:string;note:string}|{occurred_at:string}){
  return apiFetch<SalesToday>(`/distribuidora/pwa/sales/journeys/${journeyId}/clients/${clientId}/attention`,{method:"PUT",cache:"no-store",body:JSON.stringify({expected_date:date,status,expected_status:expected,...details})})
}
export type SalesClientStats={decline:number|null;last_net:number|null;net_history:number|null;last_purchase:string|null;days_without_purchase:number|null;purchases_180d:number;purchases_30d:number;credits_30d:number;credit_net_30d:number|string|null;credit_gross_30d:number|string;net_30d:number|string|null;gross_30d:number|string}
export type SalesPortfolioClient=SalesClientStats&{client_id:number;display_name:string;rut?:string|null;city:string|null;phone:string|null;no_geo?:boolean;no_phone?:boolean}
export type SalesCoverage={comparison_complete:boolean;closed:number;expected:number;recent_complete:boolean}
export type SalesPortfolio={coverage:SalesCoverage;items:SalesPortfolioClient[];has_more:boolean;offset:number;date:string;history_from:string;source:string;recovery_days:number}
export type SalesProductHistory={photo?:string|null;units_per_box?:number|null;available?:number|null;price_gross?:number|null;variant_id:number;product_name:string|null;product_type:string|null;variant:string|null;sku:string|null;purchases:number;units:number|string;last_purchase:string}
export type BuyingSignal = {
  linked?:{variant:number; together:number}[]
  variant_id:number
  purchases:number
  last_purchase:string
  last_paid?:number|null
  interval_days?:number|null
  typical_units?:number|null
  last_units?:number|null
}
export type MarketSignal = {city:string; variant:number; buyers:number} & (
  {anchor:number; together:number} | {stores:number; repeat:number}
)
export type SalesClientProfile={buying_signals?:BuyingSignal[];history?:{day:string;channel:string;status:string;reason:string|null;note:string|null}[];coverage:SalesCoverage;client:{client_id:number;display_name:string;city:string|null;phone:string|null;observations:string|null};stats:SalesClientStats;recent_purchases:{purchase_date:string;document_type_id:number;number:number|null;amount:number|string;net:number|string|null}[];habitual:SalesProductHistory[];not_recent:SalesProductHistory[];date:string;history_from:string;source:string}
export function getSalesPortfolio(mode:"all"|"inactive"|"no_history"|"no_geo"|"no_phone",q:string,offset:number,signal?:AbortSignal,sort="oldest"){
  return apiFetch<SalesPortfolio>("/distribuidora/pwa/sales/clients?"+new URLSearchParams({sort,mode,q,offset:String(offset)}),{cache:"no-store",signal})
}
export function getSalesClientProfile(id:number,signal?:AbortSignal){
  return apiFetch<SalesClientProfile>("/distribuidora/pwa/sales/clients/"+id,{cache:"no-store",signal})
}

export type OpportunityProduct = {
  variant_id:number; name:string; description:string; category:string|null; units_per_box:number|null
  before_units:number; recent_units:number; last_purchase:string; status:"lost"|"down"
}
export type SalesOpportunity = {
  id:number; seller:string; name:string; city:string|null
  before_net:number; recent_net:number; before_days:number; recent_days:number; last_purchase:string
  risk:boolean; sustained:boolean; ordered_today:boolean; products:OpportunityProduct[]
}
export type SalesOpportunities = {
  date:string; through:string; seller:string; complete:boolean; products_complete:boolean; orders_complete:boolean
  supplementary_complete?:boolean; baseline_complete?:boolean; omitted_products?:number
  items:SalesOpportunity[]
}
export function getSalesOpportunities(signal:AbortSignal){
  return apiFetch<SalesOpportunities>("/distribuidora/pwa/sales/opportunities",{signal,cache:"no-store"})
}

export type SalesCalls = {
  date: string
  items: {id:number; name:string; city:string|null; phone:string|null; phone_only:boolean|null;
          attempts:number; reached:number; last_result:SalesAttentionStatus|null; last_at:string|null}[]
}
export function getSalesCalls(signal:AbortSignal) {
  return apiFetch<SalesCalls>("/distribuidora/pwa/sales/calls", {signal,cache:"no-store"})
}
export function recordSalesCall(client_id:number,expected_date:string,status:SalesAttentionStatus,request_id:string) {
  return apiFetch<SalesCalls>("/distribuidora/pwa/sales/calls", {
    method:"POST",cache:"no-store",body:JSON.stringify({client_id,expected_date,status,request_id})
  })
}

export type SellerOrders = {
  date:string
  items:{code:string;orders:number;customers:number;net:number|null;synced:string|null
    details:{number:number;client:number|null;net:number|null}[]}[]
}
export function getSellerOrders(signal:AbortSignal){
  return apiFetch<SellerOrders>("/distribuidora/pwa/sales/orders",{cache:"no-store",signal})
}
export type CommercialResults={date:string;closed:number;expected:number;net:number|null;buyers:number;plan:null|{focus:string;offers:string;net_goal:number|null;client_goal:number|null}}
export function getCommercialResults(signal:AbortSignal){
  return apiFetch<CommercialResults>("/distribuidora/pwa/sales/results",{signal,cache:"no-store"})
}
export type SalesCatalog={more:boolean;items:{
  mode?:"pending"|"boxes"|"sacks"|"packs"|"flour"|"bottles"
  restriction?:"total"|"volume"|null;conflict?:boolean;joker?:boolean|null
  special?:{minimum:number;rate:number;box:number}
  id:number;name:string;category:string|null;description:string;code:string;units_per_box:number|null;photo:string|null;route_price:number|null;available:number|null;api_fetched_at:string|null}[]}
export function getSalesCatalog(q:string,signal:AbortSignal){
  return apiFetch<SalesCatalog>("/distribuidora/pwa/sales/catalog?q="+encodeURIComponent(q),{signal,cache:"no-store"})
}
export type RouteSummary={date:string;items:Record<string,{days:number;net:number|null}>;coverage:SalesCoverage}
export function getRouteSummary(signal:AbortSignal){
  return apiFetch<RouteSummary>("/distribuidora/pwa/sales/route-summary",{signal,cache:"no-store"})
}

export type FieldProduct=SalesCatalog["items"][number]&{
  rotation?:"idle"|"slow"
  route_at?:string|null; island_at?:string|null; bar_code:string|null; route_net:number|null; island_price:number|null; island_net:number|null
}
export type FieldCatalog={market?:MarketSignal[];price_source?:string;seller:string;date:string;melinka:number[];items:FieldProduct[]}
export function getFieldCatalog(signal:AbortSignal){
  return apiFetch<FieldCatalog>("/distribuidora/pwa/sales/field-catalog",{signal,cache:"no-store"})
}

export type SalesStrategy={policy?:import("./discounts").DiscountPolicy|null;revision?:number;id:number;title:string;description:string;flyer:string;starts_on:string;ends_on:string;highlighted:boolean}
export type WeeklyFocusItem={id:number;reason:string;name?:string;description?:string;bar_code?:string}
export type SalesPublications={seller:string;date:string;strategies:SalesStrategy[];focus:{week_start:string;revision:number;items:WeeklyFocusItem[]}}
export function getSalesPublications(signal:AbortSignal){
  return apiFetch<SalesPublications>("/distribuidora/pwa/sales/publications",{signal,cache:"no-store"})
}

export function checkRecovery(client:number,action:SalesStrategy,last:string,day:string,confirm:boolean){
  return apiFetch<{registered:boolean;rate:number}>("/distribuidora/pwa/sales/clients/"+client+"/recovery",{
    method:"POST",cache:"no-store",body:JSON.stringify({strategy_id:action.id,revision:action.revision,
      expected_date:day,last_purchase:last,confirm})
  })
}

export type DiscountTicket={ticket:string;status:"pending"|"approved"|"rejected";gross:number}
export function discountTicket(ticket:string,body:string,create=false){
  return apiFetch<DiscountTicket>("/distribuidora/pwa/sales/discount-requests/"+encodeURIComponent(ticket)+(create?"":"/check"),
    {method:create?"PUT":"POST",body,cache:"no-store"})
}
export function cancelDiscount(ticket:string){
  return apiFetch<{cancelled:boolean}>("/distribuidora/pwa/sales/discount-requests/"+encodeURIComponent(ticket)+"/cancel",
    {method:"POST",cache:"no-store"})
}

export type ContactData={geo_verified?:boolean;phone:string;alternate:string;verified:boolean;whatsapp:"none"|"phone"|"alternate";lat:number|null;lon:number|null;person:string;schedule:string;note:string}
export type SalesContact={registered_name?:string|null;id:number;version:string;seller:string;name:string;city:string|null;rut:string|null;data:ContactData;original:string;updated:string|null;pending:boolean}
const contactsPath="/distribuidora/pwa/sales/contacts"
export function getContacts(signal:AbortSignal){
  return apiFetch<{seller:string;items:SalesContact[]}>(contactsPath,{signal,cache:"no-store"})
}
export function sendContact(entry:QueuedContact,signal:AbortSignal){
  return apiFetch<SalesContact>(contactsPath+"/"+entry.row.id+"/"+entry.ticket,{method:"PUT",signal,
    body:JSON.stringify(contactPayload(entry))})
}

export function getRecovery(signal:AbortSignal){
  return apiFetch<import("./sales-recovery").Recovery>("/distribuidora/pwa/sales/recovery",{cache:"no-store",signal})
}
export function saveRecovery(id:number,body:object){
  return apiFetch<{saved:boolean}>("/distribuidora/pwa/sales/recovery/"+id,{method:"POST",body:JSON.stringify(body)})
}

export type RecoveryTask={client_id:number;deadline:string;attempts:number;reached_at:string|null}
export function getRecoveryTasks(signal:AbortSignal){
  return apiFetch<{seller:string;items:RecoveryTask[]}>("/distribuidora/pwa/sales/recovery-tasks",{cache:"no-store",signal})
}
