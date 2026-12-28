import { getApiBaseUrl } from "@/lib/api-base"
import { getAuthHeaders } from "@/lib/api"

export type Worker = { key: string; name: string }
export type Verdict = "met" | "failed" | "pending" | "excluded"
export type Member = Worker & {
  role: "chofer" | "peoneta"
  status: Verdict
  reason: string | null
}
export type Route = {
  plan_id: number
  code: string
  date: string
  truck: string
  driver_user_id: number | null
  driver_name: string | null
  assistant_count: number | null
  clients: number
  delivered: number
  partial: number
  failed: number
  missing: number
  boxes: number
  boxes_pending: boolean
  status: "met" | "pending" | "excluded"
  boxes_override: number | null
  box_reason: string | null
  flags: string[]
  crew: Member[]
  stops: { client: string; status: string; reason: string | null; boxes: number | null }[]
}
export type Person = Worker & {
  met: number
  evaluable: number
  pending: number
  excluded: number
  percent: number | null
  boxes: number
  boxes_pending: boolean
  route_bonus: number | null
  box_bonus: number | null
  total: number | null
}
export type Tier = { min: number; amount: number }
export type Report = {
  month: string
  revision: string
  closed: boolean
  closed_at: string | null
  problems: string[]
  policy: { version: string; routes: Tier[]; boxes: Tier[] }
  workers: Worker[]
  routes: Route[]
  people: Person[]
  history: { at: string; actor: string; action: string; plan_id: number | null; reason: string }[]
}

export type Update =
  | { action: "workers"; name: string }
  | { action: "crew"; plan_id: number; keys: string[]; reason: string }
  | { action: "boxes"; plan_id: number; boxes: number | null; reason: string }
  | { action: "review"; plan_id: number; key: string; status: Verdict; reason: string }
  | { action: "close" | "reopen"; reason: string }

export class ReportError extends Error {
  constructor(message: string, readonly status: number) { super(message) }
}

export async function requestReport(month: string, signal: AbortSignal, edit?: { revision: string; update: Update }) {
  const target = getApiBaseUrl() + "/distribuidora/bonos-transporte"
  const { action, ...payload } = edit?.update ?? { action: undefined }
  const url = target + (action ? "/" + action : "?month=" + encodeURIComponent(month))
  const res = await fetch(url, {
    method: action ? "POST" : "GET",
    body: edit ? JSON.stringify({ month, revision: edit.revision, ...payload }) : undefined,
    signal,
    headers: getAuthHeaders(),
    cache: "no-store",
  })
  const data = await res.json().catch(() => null)
  if (!res.ok) {
    const message = typeof data?.detail === "string" ? data.detail : null
    if (res.status === 403) throw new ReportError("Se requiere acceso de gerencia a Bodega Central.", 403)
    if (res.status === 401) throw new ReportError("Tu sesión ha caducado. Vuelve a ingresar.", 401)
    throw new ReportError(message || "No se pudo completar la operación (" + res.status + ").", res.status)
  }
  if (data?.month !== month || !data.revision ||
    ![data.routes, data.workers, data.people, data.history, data.problems].every(Array.isArray)) {
    throw new Error("Respuesta incompleta")
  }
  return data as Report
}

export function excluded(route: Route) {
  return route.crew.length ? route.crew.every(p => p.status === "excluded") : route.status === "excluded"
}

export function incompleteCrew(route: Route) {
  return crewGaps(route).length > 0
}

export function needsReview(route: Route) {
  if (incompleteCrew(route)) return true
  if (excluded(route)) return false
  return route.boxes_pending || route.crew.some(p => p.status === "pending") ||
    (!route.crew.length && route.status === "pending")
}

export function validSelection(route: Route, selected: string[]) {
  return selected.length === route.assistant_count && new Set(selected).size === selected.length &&
    selected.every(key => key && !route.crew.some(p => p.role === "chofer" && p.key === key))
}

export type Save = (update: Update) => Promise<boolean>

export function boxInput(value: string) {
  if (!/^\d+(?:[.,]\d{1,4})?$/.test(value.trim())) return null
  const n = Number(value.replace(",", "."))
  return n <= 100000 ? n : null
}

export function crewGaps(r: Route): string[] {
  const issues = r.flags.filter(flag => flag.startsWith("Reasigna los peonetas"))
  if (!r.driver_user_id) issues.push("Falta chofer")
  const count = r.crew.filter(p => p.role === "peoneta").length
  if (r.assistant_count == null) issues.push("Falta cantidad de peonetas")
  else if (count !== r.assistant_count) issues.push("Peonetas con nombre · " + count + "/" + r.assistant_count)
  return issues
}
