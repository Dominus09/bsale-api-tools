import { excluded, type Report } from "./report"
import { actions, timestamp, verdicts } from "./display"

type Cell = number | string | null

export async function makeWorkbook(data: Report) {
  const XLSX = await import("xlsx")
  const book = XLSX.utils.book_new()
  const heading = [
    "Simulación de transporte", data.month, data.closed ? "Cerrada" : "Abierta",
    "Sin efecto en remuneraciones", data.policy.version, "Solo ERP · Excluye viajes solo en Excel o PDF",
  ]

  function sheet(name: string, header: string[], rows: Cell[][]) {
    // Cada texto, incluidos los motivos y nombres escritos por usuarios, es una celda literal.
    const values = [heading, header, ...rows].map(row => row.map(value =>
      typeof value === "string" ? { t: "s", v: value } : value,
    ))
    const tab = XLSX.utils.aoa_to_sheet(values)
    tab["!cols"] = header.map((h, i) => ({
      wch: Math.min(55, Math.max(16, h.length, heading[i]?.length ?? 0, ...rows.slice(0, 100).map(r => String(r[i] ?? "").length)) + 2),
    }))
    XLSX.utils.book_append_sheet(book, tab, name)
  }

  sheet("Por persona", [
    "Código", "Nombre", "Cumplidas", "Evaluables", "En revisión", "No evaluables", "Cumplimiento (%)",
    "Cajas equivalentes", "Revisar cajas", "Rutas (CLP)", "Cajas (CLP)", "Total estimado (CLP)",
  ], data.people.map(p => [
    p.key, p.name, p.met, p.evaluable, p.pending, p.excluded, p.percent, p.boxes, p.boxes_pending ? "Sí" : "No",
    p.route_bonus, p.box_bonus, p.total,
  ]))
  // Una sola fila por despacho para evitar multiplicar las cajas físicas por la tripulación.
  sheet("Volumen por ruta", [
    "Fecha", "Plan", "Camión", "Clientes", "Completas", "Parciales", "Sin entrega", "Sin registro",
    "Cajas computables", "Revisar cajas", "Alertas", "Cajas ajustadas", "Motivo de ajuste", "Excluida",
  ], data.routes.map(r => [
    r.date, r.code, r.truck, r.clients, r.delivered, r.partial, r.failed, r.missing, excluded(r) ? 0 : r.boxes,
    r.boxes_pending ? "Sí" : "No", r.flags.join(" · "), r.boxes_override, r.box_reason, excluded(r) ? "Sí" : "No",
  ]))
  sheet("Evaluaciones", [
    "Fecha", "Plan", "Código", "Nombre", "Función", "Evaluación individual", "Motivo",
  ], data.routes.flatMap(r => r.crew.map(p => [
    r.date, r.code, p.key, p.name, p.role, verdicts[p.status], p.reason,
  ])))
  sheet("Historial", ["Fecha Chile", "Usuario", "Acción", "ID plan", "Motivo"],
    data.history.map(h => [timestamp(h.at), h.actor, actions[h.action] ?? h.action, h.plan_id, h.reason]))
  return book
}

export async function saveWorkbook(data: Report) {
  const book = await makeWorkbook(data)
  const XLSX = await import("xlsx")
  XLSX.writeFile(book, "Simulacion_transporte_" + data.month + ".xlsx", { compression: true })
}
