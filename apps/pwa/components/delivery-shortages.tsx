import { reasonLabel } from "@/lib/delivery-lines-ui"
import { deliveryShortages, type ResultadoDoc, type ResultadoLine } from "@/lib/resultado-summary"

const units = new Intl.NumberFormat("es-CL", { maximumFractionDigits: 6 })

export function DeliveryShortages({ docs, lines }: { docs: ResultadoDoc[], lines: ResultadoLine[] }) {
  const shortages = deliveryShortages(docs, lines)
  if (!shortages.length) return null
  return (
    <section className="card driver-shortages" aria-label="Productos no entregados">
      <h3>Productos no entregados</h3>
      <ul>
        {shortages.map(({ product, folio, planned, delivered, missing, reason, note }, index) => (
          <li key={index}>
            <strong>{product}</strong>
            <div>{folio != null && <>Folio {folio} · </>}{units.format(delivered)} de {units.format(planned)} entregadas</div>
            <div className="driver-shortage-reason">
              Sin entregar · {units.format(missing)} u{reason && " · " + reasonLabel(reason)}
            </div>
            {note && <div>{note}</div>}
          </li>
        ))}
      </ul>
    </section>
  )
}
