import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"

import { login } from "@/lib/api"

const email = "usuario@example.test"
const password = "clave-de-prueba"

describe("inicio de sesión ERP", () => {
  const request = vi.fn<typeof fetch>()

  beforeEach(() => {
    vi.useFakeTimers()
    request.mockReset()
    vi.stubGlobal("fetch", request)
  })

  afterEach(() => {
    vi.unstubAllGlobals()
    vi.useRealTimers()
  })

  it("conserva el resultado y envía las credenciales una sola vez por POST", async () => {
    const session = { token: "prueba", id: 40, email, role: "gerencia" }
    request.mockResolvedValueOnce(Response.json(session))
    await expect(login(email, password)).resolves.toEqual(session)
    expect(request).toHaveBeenCalledExactlyOnceWith(
      expect.stringMatching(/\/login$/),
      expect.objectContaining({ method: "POST", body: JSON.stringify({ email, password }) }),
    )
    expect(vi.getTimerCount()).toBe(0)
  })

  it.each([
    [401, "Credenciales inválidas"],
    [403, "Acceso denegado (403)"],
    [429, "Demasiados intentos (429)"],
    [422, "No se pudo iniciar sesión (422)"],
    [500, "no está disponible (500)"],
    [502, "no está disponible (502)"],
    [503, "no está disponible (503)"],
    [504, "tardó demasiado"],
    [524, "tardó demasiado"],
  ] as const)("clasifica HTTP %i sin mostrar el cuerpo del error", async (status, message) => {
    request.mockResolvedValueOnce(new Response("<html>Información interna</html>", { status }))
    const attempt = login(email, password)
    await expect(attempt).rejects.toThrow(message)
    await expect(attempt).rejects.not.toThrow(/Información interna/)
    if (status !== 401) await expect(attempt).rejects.not.toThrow(/credenciales/i)
    expect(request).toHaveBeenCalledTimes(1)
    expect(vi.getTimerCount()).toBe(0)
  })

  it("traduce la desconexión de Safari sin atribuirla a la contraseña", async () => {
    request.mockRejectedValueOnce(new TypeError("Load failed"))
    await expect(login(email, password)).rejects.toThrow(/conectar con el servidor/)
    expect(vi.getTimerCount()).toBe(0)
  })

  it.each(["<html>Error interno</html>", "{}"])("rechaza respuestas inválidas con HTTP 200", async body => {
    request.mockResolvedValueOnce(new Response(body))
    await expect(login(email, password)).rejects.toThrow("Respuesta de autenticación inválida")
    expect(vi.getTimerCount()).toBe(0)
  })

  it.each(["cabeceras", "cuerpo"])("interrumpe la espera de %s sin reenviar la clave", async phase => {
    request.mockImplementationOnce(async (_, init) => {
      const signal = init!.signal!
      if (phase === "cabeceras") {
        return new Promise<Response>((_, reject) => {
          signal.addEventListener("abort", () => reject(signal.reason), { once: true })
        })
      }
      return new Response(new ReadableStream({
        start(stream) {
          signal.addEventListener("abort", () => stream.error(signal.reason), { once: true })
        },
      }))
    })
    const failure = expect(login(email, password)).rejects.toThrow(/tardó demasiado/)
    await vi.advanceTimersByTimeAsync(25_000)
    await failure
    expect(request).toHaveBeenCalledTimes(1)
    expect(vi.getTimerCount()).toBe(0)
  })
})
