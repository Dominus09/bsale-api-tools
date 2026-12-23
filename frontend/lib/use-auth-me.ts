"use client"

import { createContext, useCallback, useEffect, useRef, useState, useSyncExternalStore } from "react"

import { getAuthMe, isAuthenticated, type AuthMeResponse } from "@/lib/api"
import type { StaffUserLike } from "@/lib/permissions"

export type AuthMeLoadState = "loading" | "ok" | "unauthorized" | "unavailable"
export const LabelsOnlyContext = createContext(false)

export function staffFromAuthMe(me: AuthMeResponse): StaffUserLike {
  return {
    id: me.id,
    role: me.role,
    email: me.email,
    is_owner: me.is_owner === true,
    management_access: me.management_access,
    admin_access: me.admin_access,
    erp_capabilities: me.erp_capabilities ?? [],
    permissions: me.permissions,
  }
}

/** Cache compartida: sidebar + página no disparan /auth/me en paralelo. */
const AUTH_ME_TTL_MS = 30_000
let cachedMe: { token: string; at: number; data: AuthMeResponse } | null = null
let inFlightMe: { token: string; request: Promise<AuthMeResponse> } | null = null

function readToken() {
  return localStorage.getItem("token")
}

function subscribeSession(notify: () => void) {
  function onStorage(event: StorageEvent) {
    if (event.key === "token" || event.key === null) notify()
  }
  window.addEventListener("storage", onStorage)
  window.addEventListener("pageshow", notify)
  window.addEventListener("focus", notify)
  return () => {
    window.removeEventListener("storage", onStorage)
    window.removeEventListener("pageshow", notify)
    window.removeEventListener("focus", notify)
  }
}

async function fetchAuthMeShared(token: string, force = false): Promise<AuthMeResponse> {
  if (!force && cachedMe?.token === token && Date.now() - cachedMe.at < AUTH_ME_TTL_MS) {
    return cachedMe.data
  }
  if (!force && inFlightMe?.token === token) {
    return inFlightMe.request
  }
  cachedMe = null
  const request = getAuthMe()
    .then((data) => {
      if (inFlightMe?.request === request && readToken() === token) {
        cachedMe = { token, at: Date.now(), data }
      }
      return data
    })
    .finally(() => {
      if (inFlightMe?.request === request) inFlightMe = null
    })
  inFlightMe = { token, request }
  return request
}

/**
 * Carga GET /auth/me para autorización UI (Bearer desde localStorage.token).
 * En loading/unauthorized/unavailable no se deben mostrar acciones sensibles.
 */
export function useAuthMe() {
  const token = useSyncExternalStore(subscribeSession, readToken, () => null)
  const [verifiedToken, setVerifiedToken] = useState<string | null>(null)
  const sequence = useRef(0)
  const [meState, setMeState] = useState<AuthMeLoadState>("loading")
  const [staff, setStaff] = useState<StaffUserLike | null>(null)

  const reload = useCallback(async (force = false) => {
    const call = ++sequence.current
    setMeState("loading")
    setStaff(null)
    if (token !== readToken()) return
    if (!token || !isAuthenticated()) {
      setVerifiedToken(null)
      setMeState("unauthorized")
      return
    }
    try {
      const me = await fetchAuthMeShared(token, force)
      if (call !== sequence.current || token !== readToken()) return
      setVerifiedToken(token)
      if (
        !me?.email || !("role" in me) ||
        ("has_erp_access" in me && me.has_erp_access === false) ||
        (me.apps && !me.apps.includes("erp"))
      ) {
        setMeState("unauthorized")
        return
      }
      setStaff(staffFromAuthMe(me))
      setMeState("ok")
    } catch (e) {
      if (call !== sequence.current || token !== readToken()) return
      setVerifiedToken(token)
      const msg = e instanceof Error ? e.message : ""
      if (/401|sesión|autentic/i.test(msg)) {
        setMeState("unauthorized")
      } else {
        setMeState("unavailable")
      }
      setStaff(null)
    }
  }, [token])

  useEffect(() => {
    void reload(false)
    return () => { sequence.current += 1 }
  }, [reload])

  const reloadForced = useCallback(() => reload(true), [reload])

  // Ocultar de inmediato el perfil anterior mientras se valida otra sesión.
  const current = token === verifiedToken
  return {
    meState: current ? meState : "loading" as const,
    staff: current ? staff : null,
    reload: reloadForced,
  }
}
