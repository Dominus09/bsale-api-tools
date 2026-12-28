import { normalize } from "./recovery-model"

export type ProductChange = {
  variant_id: number
  name: string
  category: string | null
  description: string
  units_per_box: number | null
  before_units: number
  recent_units: number
  last_purchase: string
  status: "lost" | "down"
}

export type Opportunity = {
  id: number
  name: string
  city: string | null
  seller: string
  before_net: number
  recent_net: number
  before_days: number
  recent_days: number
  last_purchase: string
  risk: boolean
  sustained: boolean
  ordered_today: boolean
  products: ProductChange[]
}

export type OpportunityReport = {
  date: string
  through: string
  complete: boolean
  supplementary_complete: boolean
  baseline_complete: boolean
  omitted_products: number
  products_complete: boolean
  orders_complete: boolean
  items: Opportunity[]
}

export const views = {
  all: "Por revisar", sustained: "Prioridad alta", risk: "Baja de neto",
  lost: "Sin recompra", down: "Menos unidades", ordered: "Con OC hoy",
}
export type View = keyof typeof views
export const initial = {seller: "", city: "", category: "", query: "", view: "all" as View}
export const netDrop = (row: Opportunity) => row.before_net - row.recent_net

// A matching category, format and change must refer to the same product.
// Keep each customer once even when several variants match.
export function filterOpportunities(report: OpportunityReport, filters: typeof initial) {
  const {seller, city, category, query, view} = filters
  const q = normalize(query)
  const rows: Opportunity[] = []
  const counts = {all: 0, sustained: 0, risk: 0, lost: 0, down: 0, ordered: 0}
  for (const row of report.complete ? report.items : []) {
    if ((seller && seller !== row.seller) || (city && city !== row.city)) continue
    const clientMatch = !q || normalize(row.name).includes(q)
    const products = report.products_complete ? row.products.filter(p =>
      (!category || p.category === category) &&
      (clientMatch || normalize(p.name + " " + p.description).includes(q))
    ) : []
    if (!products.length && (!row.risk || category || !clientMatch)) continue
    const match = {
      ordered: row.ordered_today,
      all: !row.ordered_today,
      risk: !row.ordered_today && row.risk,
      sustained: !row.ordered_today && row.sustained && report.baseline_complete,
      lost: !row.ordered_today && products.some(p => p.status === "lost"),
      down: !row.ordered_today && products.some(p => p.status === "down"),
    }
    for (const key of Object.keys(match) as View[]) if (match[key]) counts[key]++
    if (match[view]) rows.push({
      ...row,
      sustained: match.sustained,
      products: view === "lost" || view === "down" ? products.filter(p => p.status === view) : products,
    })
  }
  rows.sort((a,b) => Number(b.sustained) - Number(a.sustained) || Number(b.risk) - Number(a.risk)
    || netDrop(b) - netDrop(a) || a.name.localeCompare(b.name,"es") || a.id - b.id)
  const risks = rows.filter(r => r.risk)
  return {rows, counts, risks: risks.length, gap: risks.reduce((sum,r) => sum + netDrop(r), 0)}
}

const number = new Intl.NumberFormat("es-CL", {maximumFractionDigits: 3})
export function quantity(value: number, size: number | null) {
  if (!value || !size || size <= 1 || !Number.isInteger(size) || value < size) return number.format(value)+" un."
  const boxes = Math.floor(value / size)
  const extra = value % size
  return number.format(boxes)+(boxes === 1 ? " caja" : " cajas")+(extra ? " + "+number.format(extra)+" un." : "")
}
