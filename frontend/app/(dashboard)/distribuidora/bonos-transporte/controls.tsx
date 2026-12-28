import { useState, type ReactNode } from "react"
import { Loader2 } from "lucide-react"

import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { cn } from "@/lib/utils"
import { amount, money, verdicts } from "./display"
import type { Report, Verdict } from "./report"

export const selectClass = "block mt-1 w-full rounded-md border bg-background px-2 py-2 text-sm text-foreground"

export function VerdictLabel({ status }: { status: Verdict }) {
  return (
    <span className={cn("inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-medium", {
      "bg-emerald-500/10 text-emerald-800 dark:text-emerald-300": status === "met",
      "bg-amber-500/10 text-amber-800 dark:text-amber-300": status === "pending",
      "bg-destructive/10 text-destructive": status === "failed",
      "bg-muted text-muted-foreground": status === "excluded",
    })}>
      <span className="size-1.5 rounded-full bg-current" />{verdicts[status]}
    </span>
  )
}

export function ReasonForm({ label, submit, disabled, busy, children }: {
  label: string
  submit: (reason: string) => Promise<boolean>
  disabled?: boolean
  busy: boolean
  children?: ReactNode
}) {
  const [text, setText] = useState("")
  const reason = text.trim().replace(/\s+/g, " ")
  return (
    <form className="space-y-3" onSubmit={e => {
      e.preventDefault()
      if (!busy && !disabled && reason.length >= 5) void submit(reason).then(done => { if (done) setText("") })
    }}>
      {children}
      <label className="block text-sm">
        Motivo o respaldo
        <Input className="mt-1 bg-background" placeholder="Escribe al menos 5 caracteres" value={text}
          onChange={e => setText(e.target.value)} maxLength={300} required disabled={busy} />
      </label>
      <Button type="submit" disabled={disabled || busy || reason.length < 5}>
        {busy && <Loader2 className="animate-spin" />}{label}
      </Button>
    </form>
  )
}

export function Policy({ policy }: { policy: Report["policy"] }) {
  return (
    <details className="rounded-xl border bg-card px-4 py-3 text-sm">
      <summary className="cursor-pointer font-medium">Tramos de la simulación · {policy.version}</summary>
      <div className="mt-4 grid gap-x-8 gap-y-4 sm:grid-cols-2">
        {(["routes", "boxes"] as const).map(kind => (
          <section key={kind}>
            <h3 className="mb-2 font-semibold">{kind === "routes" ? "Cumplimiento de rutas" : "Cajas equivalentes entregadas"}</h3>
            {policy[kind].map(tier => (
              <div key={tier.min} className="flex justify-between border-t py-1.5 tabular-nums">
                <span>Desde {amount(tier.min)}{kind === "routes" && "%"}</span>
                <b>{money(tier.amount)}</b>
              </div>
            ))}
          </section>
        ))}
      </div>
      <p className="mt-3 text-muted-foreground">
        En cada bono cuenta el mayor tramo alcanzado. El cumplimiento solo considera rutas evaluables.
        Cada participante recibe el volumen de su ruta. El resumen físico lo cuenta una sola vez.
      </p>
    </details>
  )
}
