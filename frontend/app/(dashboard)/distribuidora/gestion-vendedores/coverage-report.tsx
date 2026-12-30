import { date } from "./recovery-model"
import { bands, defaults, groups, netTotal, type Plan, type Report, type Row, type Seller } from "./coverage-model"
import { printStyles } from "./coverage-print"

const pesos = new Intl.NumberFormat("es-CL", { style: "currency", currency: "CLP", maximumFractionDigits: 0 })
const percent = new Intl.NumberFormat("es-CL", { style: "percent", maximumFractionDigits: 1 })
const calendar = new Intl.DateTimeFormat("es-CL", { weekday: "long", day: "numeric", month: "long", year: "numeric", timeZone: "UTC" })
const amount = (net: number | null) => net == null ? "—" : pesos.format(net)
function longDate(day: string) {
  const value = new Date(day + "T00:00:00Z")
  return Number.isFinite(value.getTime()) ? calendar.format(value).replace(",", "") : "por confirmar"
}

type SummaryProps = {
  report: Report; plan: Plan; rows: Row[]; team: Seller[]; owner: string
  selection: Row[] | null; caption?: string; share?: string
}

export const caution = (r: Report) => [
  r.closed < r.expected && "Faltan cierres de ventas ("+r.closed+" de "+r.expected+" días completos).",
  !r.supplementary_complete && "Falta validar vales o boletas manuales.",
  r.in_progress && "El día de corte sigue en curso.",
].filter(Boolean).join(" ")

function count(rows: Row[]) {
  const priority = rows.filter(r => r.priority)
  return {
    size: rows.length, priority: priority.length,
    frequent: priority.filter(r => r.frequency === bands[0]).length,
    contact: rows.filter(r => r.action === groups[1]).length,
    reserve: rows.filter(r => r.action === groups[2]).length,
    net: netTotal(rows),
    priorityNet: priority.length ? netTotal(priority) : 0,
  }
}

export function summarizeCoverage(team: Seller[], rows: Row[]) {
  const distribution = team.flatMap(s => {
    const assigned = rows.filter(r => r.assignee === s.code)
    if (!assigned.length) return []
    const sectors = new Map<string, number>()
    for (const r of assigned) sectors.set(r.sector, (sectors.get(r.sector) ?? 0) + 1)
    return [{
      ...s, ...count(assigned),
      sectors: Array.from(sectors).sort(([a,n],[b,m]) => m - n || a.localeCompare(b, "es")),
    }]
  }).sort((a,b) => Number(!a.code) - Number(!b.code) || b.size - a.size)
  return { totals: count(rows), distribution, unassigned: rows.filter(r => !r.assignee).length }
}

function ratio(part: number | null, base: number | null) {
  return part != null && base != null && base > 0 && part >= 0 && part <= base ? part / base : null
}

function Comparison({label, value, portion}: {label: string; value: string; portion: number | null}) {
  return <div className="cr-compare">
    <span>{label}</span><b>{value}</b>
    <div className="cr-track" aria-hidden="true">
      {portion != null && <div style={{width: (portion * 100) + "%"}}/>}
    </div>
    <strong>{portion == null ? "—" : percent.format(portion)}</strong>
  </div>
}

function figures(g: ReturnType<typeof count>) {
  return <><td>{g.size}</td><td className="cr-emphasis">{g.priority}</td>
    <td>{g.contact}</td><td>{g.reserve}</td><td>{amount(g.net)}</td></>
}

export function CoverageOverview({plan, report, owner, stats}: Pick<SummaryProps,"plan"|"report"|"owner"> & {
  stats: ReturnType<typeof summarizeCoverage>
}) {
  const { totals: t, distribution, unassigned } = stats
  const share = ratio(t.priorityNet, t.net)
  const criteria = plan.thresholds ?? defaults
  const warning = caution(report)
  const additional = t.priority - t.frequent
  const largest = distribution.find(d => d.code)
  const focus = largest && ratio(largest.priorityNet, largest.net)

  return <>
    <div className="cr-brand">
      <div><img src="/icons/pwa/icon-512.png" alt="" width={44} height={44}/><b>La Quillotana</b><span>Bodega Central</span></div>
      <div>Propuesta para gerencia</div>
    </div>
    <h1>Cobertura de {owner}</h1>
    <p className="cr-period">Desde el {longDate(plan.start)} <span>·</span> Regreso {plan.returnDate ? "el "+longDate(plan.returnDate) : "por confirmar"}</p>
    {warning && <p className="cr-warning"><b>Datos preliminares.</b> {warning}</p>}
    <div className="cr-lead">
      <div className="cr-label">Prioridad comercial</div>
      <h2>{share != null && t.priority > 0
        ? <>{t.priority} {t.priority === 1 ? "cliente concentra" : "clientes concentran"} el <em>{percent.format(share)}</em> de la venta neta</>
        : t.size === 0 ? "Sin clientes en la cartera" : <>{t.priority} de {t.size} clientes con prioridad</>}</h2>
      <p>{t.frequent} por frecuencia{!!additional && " · "+additional+" por monto"} <span>·</span> Ventas del {date(report.start)} al {date(report.cutoff)}</p>
      <Comparison label="Clientes" value={t.priority+" de "+t.size} portion={ratio(t.priority, t.size)}/>
      <Comparison label="Venta neta" value={amount(t.priorityNet)+" de "+amount(t.net)} portion={share}/>
    </div>
    <div className="cr-section">
      <h2>Distribución de la cartera</h2>
      <strong>{t.size > 0 && !unassigned ? t.size+" con responsable" : unassigned+" por definir"}</strong>
    </div>
    <table className="cr-owners">
      <thead><tr><th>Responsable y sectores</th><th>Total</th><th>Prioridad</th><th>Contacto</th><th>Reserva</th><th>Venta neta</th></tr></thead>
      <tbody>{distribution.map(d => <tr key={d.code}>
        <th scope="row">{d.name}
          <span>{d.sectors.map(([name,n],index) => <span key={name} className="cr-sector">
            {name}{d.sectors.length > 1 && " ("+n+")"}{index < d.sectors.length - 1 && ", "}
          </span>)}</span>
        </th>{figures(d)}</tr>)}
        <tr className="cr-total"><th scope="row">Toda la cartera</th>{figures(t)}</tr>
      </tbody>
    </table>
    {largest && focus != null && largest.priority > 0 && distribution.length > 1 &&
      <div className="cr-focus">
        <b>{largest.name}</b>
        <p>{largest.priority === 1 ? "El cliente prioritario generó" : "Los "+largest.priority+" clientes prioritarios generaron"} <b>{amount(largest.priorityNet)}</b>, el <b>{percent.format(focus)}</b> de la venta neta del grupo.</p>
      </div>}
    <div className="cr-method">
      <h3>Criterios de atención</h3>
      <p><b>Prioridad.</b> Se exige una compra en los últimos 30 días. Además, el cliente debe haber comprado en {criteria.days} o más días distintos{criteria.months > 1 && ", repartidos en al menos "+criteria.months+" meses"}{criteria.amount > 0 && ", o haber acumulado al menos "+amount(criteria.amount)+" netos"} en el período.</p>
      <p><b>Contacto.</b> Otros compradores de los últimos 45 días. <b>Reserva.</b> Sin compras en esos 45 días.</p>
    </div>
    <div className="cr-source">
      <p>Ventas de Bodega Central en pesos chilenos. El neto descuenta las notas de crédito del período.</p>
      <p>Uso interno · La propuesta no modifica el rutero.{t.net == null && " El guion indica datos no disponibles."}</p>
    </div>
  </>
}

// Only the filtered appendix contains client names. No addresses or contact details.
export function CoverageSummary({report, plan, team, rows, selection, owner, caption, share}: SummaryProps) {
  const stats = summarizeCoverage(team, rows)
  return <article id="coverage-report">
    <style>{printStyles}</style>
    <CoverageOverview {...{report, plan, owner, stats}}/>
    {selection && <div className="cr-appendix">
      <div className="cr-label">Detalle de la selección · {owner}</div>
      <h2>{caption || "Clientes seleccionados"}</h2>
      <p>{selection.length} {selection.length === 1 ? "ficha" : "fichas"} · Venta neta {amount(netTotal(selection))}{share} · Corte {date(report.cutoff)}</p>
      {selection.length > 0 && <table>
        <thead><tr><th>Cliente</th><th>Sector</th><th>Responsable</th><th>Grupo</th><th>Días de compra</th><th>Última</th><th>Neto</th></tr></thead>
        <tbody>{selection.map(r=><tr key={r.id}><td>{r.name}</td><td>{r.sector}</td>
          <td>{team.find(s=>s.code===r.assignee)?.name}</td><td>{r.frequency}{r.byAmount?" · Por monto":""}</td><td>{r.days}</td><td>{r.last?date(r.last):"—"}</td><td>{amount(r.net)}</td></tr>)}</tbody>
      </table>}
    </div>}
  </article>
}
