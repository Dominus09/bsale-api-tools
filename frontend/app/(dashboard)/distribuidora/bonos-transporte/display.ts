const currency = new Intl.NumberFormat("es-CL", { style: "currency", currency: "CLP" })
const quantity = new Intl.NumberFormat("es-CL", { maximumFractionDigits: 4 })

export const money = (value?: number | null) => value == null ? "—" : currency.format(value)
export const amount = (value?: number | null) => value == null ? "—" : quantity.format(value)

// El redondeo visual no debe anticipar el tramo siguiente.
export const percentage = (value: number) => quantity.format(Math.floor(value * 100) / 100) + "%"

export function santiagoMonth(date = new Date()) {
  const parts = new Intl.DateTimeFormat("es-CL", {
    timeZone: "America/Santiago", year: "numeric", month: "2-digit",
  }).formatToParts(date)
  return parts.find(p => p.type === "year")!.value + "-" + parts.find(p => p.type === "month")!.value.padStart(2, "0")
}

export function monthLabel(month: string) {
  return new Intl.DateTimeFormat("es-CL", {
    year: "numeric", month: "long", timeZone: "UTC",
  }).format(new Date(month + "-01T00:00:00Z"))
}

export function dayLabel(day: string) {
  return new Intl.DateTimeFormat("es-CL", {
    day: "numeric", month: "short", timeZone: "UTC",
  }).format(new Date(day.slice(0, 10) + "T00:00:00Z"))
}

export const normalize = (value: string) =>
  value.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase().trim()

export const verdicts = {
  met: "Cumplida",
  failed: "Incumplida",
  excluded: "No evaluable",
  pending: "En revisión",
}

export const stopLabels: Record<string, string> = {
  entregado: "Entregada", parcial: "Parcial", no_entregado: "Sin entrega", pendiente: "Pendiente",
  delivered: "Entregada", completed: "Entregada", partial: "Parcial", failed: "Sin entrega",
  not_delivered: "Sin entrega", pending: "Pendiente", missing: "Sin registro",
}

export const actions: Record<string, string> = {
  workers: "Alta de peoneta", crew: "Tripulación", review: "Evaluación",
  close: "Cierre de simulación", reopen: "Reapertura",
}

export function timestamp(iso: string) {
  return new Date(iso).toLocaleString("es-CL", {
    timeZone: "America/Santiago", dateStyle: "short", timeStyle: "short",
  })
}
