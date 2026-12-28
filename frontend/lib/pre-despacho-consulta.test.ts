import { afterEach, describe, expect, it, vi } from "vitest"
import { fetchPreDespacho, type PreDespachoQuery } from "./pre-despacho-consulta"
import { PRE_DESPACHO_PAGE_LIMIT } from "./pre-despacho-range"

const query: PreDespachoQuery = {
  dateFrom: "2026-01-02", dateTo: "2026-01-04",
  dayFilters: ["lunes", "martes"], search: "local", onlyNotInvoiced: true,
}

function planning(ids: number[], more = false) {
  return Response.json({ items: ids.map(document_id => ({ document_id })), has_more: more })
}

function notes(text = "lunes") {
  return Response.json({ items: [text] })
}

afterEach(() => vi.unstubAllGlobals())

describe("Pre-despacho · recargar la consulta", () => {
  it("repite las dos lecturas sin caché y reemplaza las OC que salieron de la lista", async () => {
    const request = vi.fn<typeof fetch>()
      .mockResolvedValueOnce(planning([2, 1])).mockResolvedValueOnce(notes())
      .mockResolvedValueOnce(planning([3, 2])).mockResolvedValueOnce(notes("martes"))
    vi.stubGlobal("fetch", request)
    const first = await fetchPreDespacho(query, null, new AbortController().signal)
    const next = await fetchPreDespacho(query, first, new AbortController().signal)
    expect(first.added).toBeNull()
    expect(next.added).toEqual(new Set([3]))
    expect(next.rows.map(row => row.document_id)).toEqual([3, 2])
    expect(next.observations).toEqual(["martes"])
    expect(request).toHaveBeenCalledTimes(4)
    for (const [url, opts] of request.mock.calls) {
      expect(opts?.cache).toBe("no-store")
      expect(opts?.method ?? "GET").toBe("GET")
      const u = new URL(String(url))
      expect(u.pathname).toMatch(/dispatch-prep\/(planning-rows|observaciones)$/)
      expect(u.searchParams.get("emission_date_from")).toBe(query.dateFrom)
      expect(u.searchParams.get("emission_date_to")).toBe(query.dateTo)
      expect(u.searchParams.get("day_filter")).toBe("lunes,martes")
      expect(u.searchParams.get("offset")).toBe("0")
    }
  })

  it("respeta los filtros nuevos, sin confundir un cambio de período con nuevas OC", async () => {
    const request = vi.fn<typeof fetch>()
      .mockResolvedValueOnce(planning([1])).mockResolvedValueOnce(notes())
      .mockResolvedValueOnce(planning([5])).mockResolvedValueOnce(notes())
    vi.stubGlobal("fetch", request)
    const first = await fetchPreDespacho(query, null, new AbortController().signal)
    const updated = { ...query, dateTo: "2026-01-05", search: "50", onlyNotInvoiced: false }
    const next = await fetchPreDespacho(updated, first, new AbortController().signal)
    const params = new URL(String(request.mock.calls[2][0])).searchParams
    expect(params.get("emission_date_to")).toBe(updated.dateTo)
    expect(params.get("only_not_invoiced")).toBe("false")
    expect(params.get("search")).toBe("50")
    expect(next.added).toBeNull()
  })

  it("vuelve a leer todas las páginas abiertas y evita duplicar OC entre páginas", async () => {
    const ids = Array.from({ length: PRE_DESPACHO_PAGE_LIMIT }, (_, i) => i + 1)
    const request = vi.fn<typeof fetch>()
      .mockResolvedValueOnce(planning(ids, true)).mockResolvedValueOnce(notes())
      .mockResolvedValueOnce(planning([ids.at(-1)!, 101, 102]))
      .mockResolvedValueOnce(planning([103, ...ids.slice(0, -1)], true))
      .mockResolvedValueOnce(planning([100, 101, 102])).mockResolvedValueOnce(notes())
    vi.stubGlobal("fetch", request)
    const { signal } = new AbortController()
    const first = await fetchPreDespacho(query, null, signal)
    const more = await fetchPreDespacho(query, first, signal, true)
    expect(more.rows).toHaveLength(102)
    const next = await fetchPreDespacho(query, more, signal)
    expect(next.rows).toHaveLength(103)
    expect(next.added).toEqual(new Set([103]))
    expect(request.mock.calls.map(([url]) => new URL(String(url)).searchParams.get("offset")))
      .toEqual(["0", "0", "100", "0", "100", "0"])
  })

  it("descarta una respuesta anterior aunque el transporte ignore la cancelación", async () => {
    const ac = new AbortController()
    const request = vi.fn<typeof fetch>().mockResolvedValueOnce(planning([1]))
      .mockImplementationOnce(async () => {
        ac.abort()
        return notes("obsoleta")
      })
    vi.stubGlobal("fetch", request)
    await expect(fetchPreDespacho(query, null, ac.signal)).rejects.toMatchObject({ name: "AbortError" })
  })

  it("si fallan las observaciones conserva intacta la última consulta completa", async () => {
    const request = vi.fn<typeof fetch>()
      .mockResolvedValueOnce(planning([1])).mockResolvedValueOnce(notes())
      .mockResolvedValueOnce(planning([2])).mockResolvedValueOnce(new Response("Error", { status: 503 }))
    vi.stubGlobal("fetch", request)
    const { signal } = new AbortController()
    const first = await fetchPreDespacho(query, null, signal)
    await expect(fetchPreDespacho(query, first, signal)).rejects.toThrow("Error")
    expect(first.rows).toEqual([{ document_id: 1 }])
    expect(first.observations).toEqual(["lunes"])
  })
})
