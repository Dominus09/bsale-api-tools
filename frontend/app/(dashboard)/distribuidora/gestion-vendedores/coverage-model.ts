import { z } from "zod"
import { normalize } from "./recovery-model"

export type Seller = {code: string; name: string}
export type Customer = {
  id: number; name: string; city: string | null; address: string | null; day: string
  phone_only: boolean; has_phone: boolean; days: number; months: number; days30: number
  last: string | null; previous: string | null; net: number | null
}
export type Report = {
  seller: string; cutoff: string; start: string; closed: number; expected: number
  supplementary_complete: boolean; in_progress: boolean; items: Customer[]
}

// Only assignment decisions and thresholds travel in the private file.
// Client names, contact status and purchases are always reloaded from BC.
const thresholdSchema = z.object({
  days: z.number().int().min(2).max(30),
  months: z.number().int().min(1).max(4),
  amount: z.union([z.literal(0), z.literal(500000), z.literal(1000000), z.literal(2000000), z.literal(5000000)]),
}).strict()
type Thresholds = z.infer<typeof thresholdSchema>
export const defaults: Thresholds = {days:4, months:3, amount:1_000_000}
const planSchema = z.object({
  version: z.literal(1),
  seller: z.string().min(1),
  cutoff: z.string().date(),
  start: z.string().date(),
  returnDate: z.union([z.literal(""), z.string().date()]),
  thresholds: thresholdSchema.optional(),
  clients: z.array(z.object({
    id: z.number().int().positive().safe(),
    sector: z.string().trim().min(1).max(200),
    assignee: z.string(),
  }).strict()).max(10000),
}).strict()

export type Plan = z.infer<typeof planSchema>
export const direct = "@direct"
export const bands = ["Frecuentes", "Repetición", "Compra única", "En pausa", "Sin compra"] as const
export const priority = "Prioridad comercial"
export const groups = [priority, "Solo contacto", "Reserva"] as const
export function rule(t: Thresholds = defaults) {
  const months = t.months === 1 ? "" : " repartidos en al menos "+t.months+" meses"
  const amount = t.amount ? " También tienen prioridad quienes compraron en los últimos 30 días y acumulan al menos $"+t.amount.toLocaleString("es-CL")+" netos en el período." : " Solo se prioriza por frecuencia."
  return "Los frecuentes compraron en "+t.days+" o más días distintos"+months+", con alguna compra en los últimos 30 días."+amount+" Cada cliente prioritario se cuenta una sola vez."
}
export const otherGroups = "A los 45 días sin comprar pasan a pausa. El resto se separa por una o varias fechas de compra. Sin compra se refiere solo al período consultado."
export const initial = { assignee: "*", sector: "", frequency: "", query: "", missing: false }
export type Filters = typeof initial

export function validatePlan(raw: unknown, sellers: Seller[], today: string) {
  const result = planSchema.safeParse(raw)
  if (!result.success) throw Error("Archivo de cobertura no válido. Usa una propuesta en formato JSON.")
  const p = result.data
  if (p.cutoff > today || (p.returnDate && p.returnDate <= p.start))
    throw Error("Revisa la fecha de corte y el regreso en la propuesta.")
  if (!sellers.some(s => s.code === p.seller)) throw Error("El titular no está en el equipo activo.")
  if (new Set(p.clients.map(c => c.id)).size !== p.clients.length)
    throw Error("Hay fichas duplicadas en el archivo.")
  if (p.clients.some(c => c.assignee && c.assignee !== direct &&
      (c.assignee === p.seller || !sellers.some(s => s.code === c.assignee))))
    throw Error("Revisa los reemplazos. Deben ser vendedores activos distintos del titular.")
  return p
}

export function reconcile(report: Report, start: string, prior?: Plan) {
  if (prior && prior.seller !== report.seller) throw Error("La cartera corresponde a otro titular.")
  const old = new Map(prior?.clients.map(c => [c.id, c]))
  const clients = report.items.map(c => old.get(c.id) ?? {id:c.id, sector:c.city?.trim() || "Sin sector", assignee:""})
  const added = prior ? clients.filter(c => !old.has(c.id)).length : 0
  const removed = old.size - (clients.length - added)
  if (prior?.clients.length && removed === old.size)
    throw Error("Ninguna ficha de la propuesta coincide con la cartera vigente.")
  const plan: Plan = {
    version:1, seller:report.seller, cutoff:report.cutoff, start:prior?.start ?? start,
    returnDate:prior?.returnDate ?? "", thresholds:prior?.thresholds, clients,
  }
  return {plan, added, removed}
}

export function frequency(c: Pick<Customer,"last"|"days"|"months">, cutoff: string, t: Thresholds = defaults) {
  if (!c.days || !c.last) return bands[4]
  const gap = (Date.parse(cutoff) - Date.parse(c.last)) / 86400000
  if (gap >= 45) return bands[3]
  if (c.days >= t.days && c.months >= t.months && gap < 30) return bands[0]
  return c.days >= 2 ? bands[1] : bands[2]
}

export function rowsFor(report: Report, plan: Plan) {
  const assignments = new Map(plan.clients.map(c => [c.id, c]))
  const thresholds = plan.thresholds ?? defaults
  return report.items.map(c => {
    const group = frequency(c,report.cutoff,thresholds)
    const byAmount = thresholds.amount > 0 && group !== bands[0] && c.days30 > 0 && c.net != null && c.net >= thresholds.amount
    const action = group===bands[0] || byAmount ? priority :
      group===bands[3] || group===bands[4] ? groups[2] : groups[1]
    return {...c,...assignments.get(c.id)!,frequency:group,byAmount,action,priority:action===priority}
  }).sort((a,b) => Number(b.priority)-Number(a.priority) || bands.indexOf(a.frequency)-bands.indexOf(b.frequency)
    || b.days30-a.days30 || b.days-a.days || a.name.localeCompare(b.name,"es"))
}
export type Row = ReturnType<typeof rowsFor>[number]

export function filterRows(rows: Row[], f: Filters) {
  const query = normalize(f.query)
  return rows.filter(r =>
    (f.assignee === "*" || r.assignee === f.assignee) &&
    (!f.sector || r.sector === f.sector) &&
    (!f.frequency || r.action === f.frequency || r.frequency === f.frequency) &&
    (!f.missing || !r.has_phone) &&
    (!query || normalize([r.name, r.id, r.city, r.sector, r.address].join(" ")).includes(query)))
}

export function netTotal(rows: Row[]) {
  if (!rows.length) return null
  let total = 0
  for (const row of rows) {
    if (row.net == null || !Number.isFinite(row.net)) return null
    total += row.net
  }
  return total
}

export function assign(plan: Plan, rows: Row[], assignee: string): Plan {
  const ids = new Set(rows.map(c => c.id))
  return {...plan, clients:plan.clients.map(c => ids.has(c.id) ? {...c, assignee} : c)}
}
