import {
  getDistribuidoraDispatchPrepObservaciones,
  getDistribuidoraDispatchPrepPlanningRows,
  type DistribuidoraDispatchPrepPlanningRow as Order,
} from "@/lib/api"
import { PRE_DESPACHO_PAGE_LIMIT } from "@/lib/pre-despacho-range"

export type PreDespachoQuery = {
  dateFrom: string
  dateTo: string
  onlyNotInvoiced: boolean
  dayFilters: string[]
  search: string
}

export type PreDespachoResult = {
  query: PreDespachoQuery
  rows: Order[]
  observations: string[]
  warning: string | null
  hasMore: boolean
  nextOffset: number
  added: Set<number> | null
}

export function samePreDespachoQuery(a: PreDespachoQuery, b: PreDespachoQuery) {
  return a.dateFrom === b.dateFrom && a.dateTo === b.dateTo &&
    a.onlyNotInvoiced === b.onlyNotInvoiced && a.search === b.search &&
    [...a.dayFilters].sort().join(",") === [...b.dayFilters].sort().join(",")
}

/** Una búsqueda explícita siempre vuelve al servidor, incluso con filtros idénticos.
 * Entregar filas y observaciones juntas evita mezclar dos consultas tras un error. */
export async function fetchPreDespacho(
  query: PreDespachoQuery,
  previous: PreDespachoResult | null,
  signal: AbortSignal,
  append = false,
  onObservations?: () => void,
): Promise<PreDespachoResult> {
  const same = previous && samePreDespachoQuery(query, previous.query)
  const more = append && same
  const params = {
    emission_date_from: query.dateFrom,
    emission_date_to: query.dateTo,
    only_not_invoiced: query.onlyNotInvoiced,
    day_filter: query.dayFilters.join(",") || undefined,
    limit: PRE_DESPACHO_PAGE_LIMIT,
    signal,
  }

  // Refrescar desde la primera OC, manteniendo las páginas ya abiertas. El
  // desplazamiento se calcula sobre las filas recibidas, antes de quitar solapamientos.
  const rows = new Map<number, Order>()
  if (more) for (const row of previous.rows) rows.set(row.document_id, row)
  let offset = more ? previous.nextOffset : 0
  const pages = same && !more ? Math.max(1, Math.ceil(previous.nextOffset / params.limit)) : 1
  let hasMore = false
  let warning = more ? previous.warning : null
  for (let page = 0; page < pages; page++) {
    signal.throwIfAborted()
    const plan = await getDistribuidoraDispatchPrepPlanningRows({
      ...params, search: query.search || undefined, offset,
    })
    signal.throwIfAborted()
    for (const row of plan.items) rows.set(row.document_id, row)
    offset += plan.items.length
    warning ??= plan.warning ?? null
    hasMore = Boolean(plan.has_more && plan.items.length)
    if (!hasMore) break
  }

  let observations: string[]
  if (more) {
    observations = previous.observations
  } else {
    onObservations?.()
    const obs = await getDistribuidoraDispatchPrepObservaciones({ ...params, offset: 0 })
    signal.throwIfAborted()
    observations = obs.items
    warning ??= obs.warning ?? null
  }

  const added = same && !more ? new Set(rows.keys()) : null
  if (added && previous) for (const row of previous.rows) added.delete(row.document_id)
  return { query, rows: [...rows.values()], observations, warning, hasMore, nextOffset: offset, added }
}
