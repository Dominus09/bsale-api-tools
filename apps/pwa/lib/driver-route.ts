import type { SafeClientCard } from "./clients-list-safe"
import { buildAddressSearchUrl, buildGoogleMapsNavigation } from "./navigation.ts"
import { haversineMeters } from "./geo.ts"
import { outboxUiGroup, type OutboxOperation } from "./offline-outbox-types.ts"

export type RouteStop = {
  customer_key: string
  client_name?: string | null
  route_order?: number | null
  latitude?: number | null
  longitude?: number | null
  has_coordinates?: boolean
  attention_status?: string | null
  visit_status?: string | null
  closure_review_status?: string | null
  admin_review_pending?: boolean
}
export type Origin = { lat: number; lng: number }
export type LocalRecord = Pick<OutboxOperation, "op_type" | "status" | "updated_at" | "server_confirmed">
export type LocalRecords = Map<string, LocalRecord>

export function routeRecords(ops: OutboxOperation[], userId: string, planId: number, snapshotAt?: string | null) {
  const records: LocalRecords = new Map()
  for (const op of ops) {
    if (op.userId !== userId || op.planId !== planId || !op.customerKey) continue
    // Una confirmación posterior a la descarga prevalece sobre esa copia antigua.
    // Ante una nueva lectura del servidor siempre prevalece la visita vigente.
    if (op.server_confirmed && !(snapshotAt && Date.parse(op.updated_at) > Date.parse(snapshotAt))) continue
    const current = records.get(op.customerKey)
    if (!current || (current.server_confirmed && !op.server_confirmed)) {
      const { op_type, status, updated_at, server_confirmed } = op
      records.set(op.customerKey, { op_type, status, updated_at, server_confirmed })
    }
  }
  return records
}

export function localLabel(op: LocalRecord) {
  const group = outboxUiGroup(op)
  if (op.status === "draft") return "Borrador en el teléfono"
  const what = op.op_type === "closed_store" ? "Local cerrado" : "Entrega completa"
  const state = group === "sending" ? "Enviando" : group === "review" ? "Requiere revisión"
    : group === "confirmed" ? "Confirmada" : "Por enviar"
  return what + " · " + state
}

export function attention(c: RouteStop) {
  return c.attention_status || c.visit_status || "pending"
}
export function isManaged(c: RouteStop) {
  return ["completed", "partial", "not_delivered"].includes(attention(c))
}
export function isIncident(c: RouteStop) {
  return attention(c) === "partial" || attention(c) === "not_delivered" ||
    c.closure_review_status === "pending_review" || Boolean(c.admin_review_pending)
}

// La planificación simplificada empieza en cero. Convertir una sola vez sobre
// la ruta completa (incluidas las paradas sin GPS), antes de aplicar filtros.
export function numberStops<T extends RouteStop>(stops: T[], otherStops: RouteStop[] = []): T[] {
  const zero = (c: RouteStop) => c.route_order === 0
  if (!stops.some(zero) && !otherStops.some(zero)) return stops
  return stops.map(c => typeof c.route_order === "number" && Number.isInteger(c.route_order) && c.route_order >= 0
    ? { ...c, route_order: c.route_order + 1 } : c)
}

export function callablePhone(raw: string | null | undefined) {
  const number = String(raw ?? "").trim().replace(/[() .-]/g, "")
  return /^(?:\+?56)?[2-9]\d{8}$/.test(number) ? "+56" + number.slice(-9) : null
}

export function stopLabel(c: RouteStop) {
  return typeof c.route_order === "number" && Number.isInteger(c.route_order) && c.route_order > 0
    ? c.route_order : null
}

type Destination = Pick<RouteStop, "latitude" | "longitude" | "has_coordinates"> & {
  address?: string | null
  city?: string | null
}

function validCoordinates(c: Destination): c is Destination & { latitude: number; longitude: number } {
  const { latitude, longitude } = c
  return c.has_coordinates !== false && typeof latitude === "number" && typeof longitude === "number"
    && Math.abs(latitude) <= 90 && Math.abs(longitude) <= 180 && latitude !== 0 && longitude !== 0
}

function cleanLabel(value?: string | null) {
  const label = typeof value === "string" ? value.trim().replace(/\s+/g, " ") : ""
  return /^(?:[0\s.-]+|n\/?a|s\/n|sin (?:direccion|nombre|datos?)|no informa(?:do)?)$/.test(fold(label)) ? "" : label
}

export function destinationLink(c: Destination) {
  const city = cleanLabel(c.city)
  if (c.has_coordinates && validCoordinates(c)) {
    const nav = buildGoogleMapsNavigation({ latitude: c.latitude, longitude: c.longitude, city })
    return { href: nav.google_maps_url, label: nav.likely_no_road_route ? "Ver ubicación" : "Cómo llegar", gps: true }
  }
  const address = cleanLabel(c.address)
  const href = address && buildAddressSearchUrl({ address, city })
  return href ? { href, label: "Buscar dirección", gps: false } : null
}

export function stopNames(c: Pick<SafeClientCard, "client_name" | "fantasy_name">) {
  const shop = cleanLabel(c.fantasy_name)
  const legal = cleanLabel(c.client_name)
  return {
    title: shop || legal || "Sin nombre",
    subtitle: shop && legal && fold(legal) !== fold(shop) ? legal : "",
  }
}

export function distanceTo(c: RouteStop, origin: Origin | null) {
  return origin && validCoordinates(c)
    ? haversineMeters(origin.lat, origin.lng, c.latitude, c.longitude)
    : null
}

// El orden publicado no cambia al buscar, ordenar por distancia o filtrar.
export function orderedStops<T extends RouteStop>(items: T[], origin: Origin | null = null) {
  return items.map(c => ({ c, distance_m: distanceTo(c, origin) })).sort((a, b) =>
    (a.distance_m ?? Infinity) - (b.distance_m ?? Infinity) ||
    (stopLabel(a.c) ?? Infinity) - (stopLabel(b.c) ?? Infinity) ||
    (a.c.client_name || "").localeCompare(b.c.client_name || "", "es") ||
    a.c.customer_key.localeCompare(b.c.customer_key))
}

export function nextStop<T extends RouteStop>(rows: { c: T }[], local: LocalRecords) {
  const open = rows.filter(({ c }) => !isManaged(c) && !local.has(c.customer_key))
  return open.find(({ c }) => attention(c) === "in_progress")?.c ?? open[0]?.c ?? null
}

function fold(text: string) {
  return text.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase().trim()
}

export function matchesStop(c: SafeClientCard, query: string) {
  const q = fold(query)
  if (!q) return true
  // Al indicar el tipo, evitar resultados de otra OC o una dirección con el mismo número.
  const reference = /^(folio|factura|boleta|oc)\s*(?:n[º°o.]?\s*)?[#-]?\s*([\d.]+)$/.exec(q)
  if (reference) {
    const digits = reference[2].replace(/\./g, "")
    const numbers = reference[1] === "oc" ? c.oc_numbers : c.document_numbers
    return Boolean(digits) && numbers.some(number => number.replace(/\./g, "").includes(digits))
  }
  const fields = [c.client_name, c.fantasy_name, c.city, c.address, c.observations,
    ...c.document_numbers, ...c.oc_numbers]
  const text = fields.filter((value): value is string => typeof value === "string").map(fold)
  return q.split(/\s+/).every(term => text.some(value => value.includes(term)))
}
