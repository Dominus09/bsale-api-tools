"use client"

import { LockKeyhole } from "lucide-react"
import { Suspense } from "react"

import { getStoredCompanyId } from "@/lib/api"
import { hasManagementAccess } from "@/lib/permissions"
import { useAuthMe } from "@/lib/use-auth-me"
import { TransportBoard } from "./board"

export default function BonosTransportePage() {
  const { meState, staff } = useAuthMe()
  if (meState === "loading") return <p role="status">Verificando acceso…</p>
  if (meState !== "ok" || !staff || !hasManagementAccess(staff)) {
    return (
      <div className="flex items-center gap-3 rounded-xl border bg-card p-5" role="alert">
        <LockKeyhole aria-hidden className="size-5" />
        Solo gerencia y administración pueden consultar los bonos de transporte.
      </div>
    )
  }

  if (getStoredCompanyId() !== 3) return <p role="alert">Selecciona la empresa de Bodega Central.</p>

  // Desmontar el tablero y el detalle abierto al cambiar de sesión.
  return <Suspense fallback={<p>Consultando rutas…</p>}><TransportBoard key={staff.id ?? staff.email} /></Suspense>
}
