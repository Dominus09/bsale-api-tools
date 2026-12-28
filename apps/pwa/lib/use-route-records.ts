"use client"

import { useEffect, useState } from "react"
import { getSessionUserId } from "./auth"
import { listOutboxOpsForUser } from "./offline-outbox-store"
import { routeRecords, type LocalRecords } from "./driver-route"

export function useRouteRecords(planId: number, snapshotAt?: string | null) {
  const [local, setLocal] = useState<LocalRecords>(() => new Map())
  const [revision, setRevision] = useState(0)
  useEffect(() => {
    let version = 0
    const refresh = async () => {
      const id = ++version
      const uid = getSessionUserId()
      if (!uid) return setLocal(new Map())
      const operations = await listOutboxOpsForUser(uid).catch(() => [])
      if (id === version && uid === getSessionUserId()) {
        setLocal(routeRecords(operations, uid, planId, snapshotAt))
      }
    }
    const confirmed = (e: Event) => {
      if ((e as CustomEvent).detail?.planId === planId) setRevision(n => n + 1)
    }
    const online = () => setRevision(n => n + 1)
    void refresh()
    window.addEventListener("lq-outbox-changed", refresh)
    window.addEventListener("lq-outbox-confirmed", confirmed)
    window.addEventListener("online", online)
    document.addEventListener("visibilitychange", refresh)
    return () => {
      ++version
      window.removeEventListener("lq-outbox-changed", refresh)
      window.removeEventListener("lq-outbox-confirmed", confirmed)
      window.removeEventListener("online", online)
      document.removeEventListener("visibilitychange", refresh)
    }
  }, [planId, snapshotAt])
  return { local, revision }
}
