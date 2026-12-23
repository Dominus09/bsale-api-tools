import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { GET, POST } from "@/app/api-upstream/[[...path]]/route"

const prefix = "https://erp.example.test/api-upstream"
const internal = "http://api-interna:8000"

describe("conexión del ERP a la API", () => {
  const upstream = vi.fn<typeof fetch>()
  beforeEach(() => {
    vi.stubEnv("API_PROXY_TARGET", internal)
    vi.stubEnv("NEXT_PUBLIC_API_URL", "https://public.example.test")
    vi.stubGlobal("fetch", upstream.mockReset())
    vi.spyOn(console, "error").mockImplementation(() => {})
  })
  afterEach(() => {
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
    vi.unstubAllEnvs()
  })

  it("selecciona el origen al ejecutar y conserva la ruta y los parámetros sin recodificar", async () => {
    upstream.mockImplementation(async () => Response.json({ ok: true }))
    const suffix = "/foto/valor%2Fescapado?a=2&a=3&b=orden%2B1"
    for (const [setting, expected] of [
      ["  " + internal + "/ ", internal],
      ["", "https://public.example.test"],
      [internal + "/v1/", internal + "/v1"],
    ]) {
      vi.stubEnv("API_PROXY_TARGET", setting)
      const result = await GET(new Request(prefix + suffix))
      expect(result.status).toBe(200)
      expect(String(upstream.mock.lastCall![0])).toBe(expected + suffix)
    }
  })

  it("impide que la ruta o el host del cliente cambien el destino", async () => {
    upstream.mockResolvedValueOnce(new Response(null, { status: 204 }))
    const res = await GET(new Request(prefix + "//otro.example.test/a", {
      headers: { host: "otro.example.test", authorization: "Bearer demo", connection: "x-test", "x-test": "1" },
    }))
    const [target, init] = upstream.mock.calls[0]
    expect(new URL(String(target)).origin).toBe(internal)
    const sent = new Headers(init?.headers)
    expect(sent.has("host")).toBe(false)
    expect(sent.has("x-test")).toBe(false)
    expect(sent.get("authorization")).toBe("Bearer demo")
    expect(res.status).toBe(204)
    expect(res.body).toBeNull()
  })

  it("transmite el cuerpo una vez, conserva el error de la API y desactiva caché", async () => {
    upstream.mockResolvedValueOnce(Response.json({ detail: "Inválido" }, {
      status: 401, headers: { "www-authenticate": "Bearer", "cache-control": "public" },
    }))
    const req = new Request(prefix + "/login", { method: "POST", body: "prueba" })
    const result = await POST(req)
    expect(upstream).toHaveBeenCalledTimes(1)
    expect(upstream.mock.calls[0][1]).toMatchObject({ method: "POST", cache: "no-store", redirect: "manual" })
    expect(upstream.mock.calls[0][1]?.body).toBe(req.body)
    expect(result.status).toBe(401)
    expect(result.headers.get("www-authenticate")).toBe("Bearer")
    expect(result.headers.get("cache-control")).toContain("no-store")
    expect(await result.json()).toEqual({ detail: "Inválido" })
  })

  it.each([
    [internal + "/foto/?item=1", "/api-upstream/foto/?item=1"],
    ["https://cdn.example.test/photo", "https://cdn.example.test/photo"],
  ])("mantiene redirecciones válidas sin exponer el destino interno (%s)", async (location, expected) => {
    upstream.mockResolvedValueOnce(new Response(null, { status: 307, headers: { location } }))
    const result = await GET(new Request(prefix + "/foto"))
    expect(result.headers.get("location")).toBe(expected)
    expect(result.status).toBe(307)
  })

  it.each([
    ["EAI_AGAIN", "dns", 503],
    ["ENOTFOUND", "dns", 503],
    ["ECONNREFUSED", "connect", 503],
    ["UND_ERR_CONNECT_TIMEOUT", "timeout", 504],
  ] as const)("controla %s sin repetir el POST ni registrar datos de la sesión", async (code, kind, status) => {
    upstream.mockRejectedValueOnce(Object.assign(new TypeError("privado"), { cause: { code } }))
    const result = await POST(new Request(prefix + "/login?user=privado", {
      method: "POST", body: "privado", headers: { authorization: "Bearer privado" },
    }))
    expect(result.status).toBe(status)
    expect(upstream).toHaveBeenCalledTimes(1)
    expect(console.error).toHaveBeenCalledExactlyOnceWith("[erp:api-upstream]", { kind, method: "POST", login: true })
    expect(await result.text()).not.toMatch(/privado|api-interna|credenciales/i)
  })

  it("aplica el límite breve al ingreso sin acortar las solicitudes de planificación", async () => {
    const expired = AbortSignal.abort()
    const deadline = vi.spyOn(AbortSignal, "timeout").mockReturnValue(expired)
    upstream.mockRejectedValue(new Error("abort"))
    const result = await POST(new Request(prefix + "/login", { method: "POST" }))
    expect(result.status).toBe(504)
    expect(deadline).toHaveBeenLastCalledWith(20_000)
    await GET(new Request(prefix + "/planificacion"))
    expect(deadline).toHaveBeenLastCalledWith(190_000)
  })

  it("rechaza una configuración inválida sin enviar las credenciales a otro destino", async () => {
    vi.stubEnv("API_PROXY_TARGET", "ftp://api-interna")
    const result = await POST(new Request(prefix + "/login", { method: "POST" }))
    expect(result.status).toBe(503)
    expect(upstream).not.toHaveBeenCalled()
  })
})
