export const LABELS_PATH = "/sucursales/etiquetas"
export const SUPERMARKET_COMPANY = { company_id: 3, name: "La Quillotana SpA" }
export const SUPERMARKET_LIST = { id: 12, name: "Supermercado La Quillotana" }

export function isLabelsOnlyRole(role?: string | null) {
  return role?.trim().toLowerCase() === "etiquetas"
}

export function setLabelCompany(storage: Pick<Storage, "setItem">) {
  storage.setItem("company_id", String(SUPERMARKET_COMPANY.company_id))
  storage.setItem("company_name", SUPERMARKET_COMPANY.name)
}

/** Usar solo con el rol confirmado por /auth/me. Ninguna subruta hereda el acceso. */
export function dashboardRedirect(role: string | null | undefined, pathname: string, companyId: string | null) {
  if (isLabelsOnlyRole(role)) {
    return pathname === LABELS_PATH || pathname === LABELS_PATH + "/" ? null : LABELS_PATH
  }
  return companyId ? null : "/company-selector"
}
