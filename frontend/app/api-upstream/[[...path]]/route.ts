import { BROWSER_API_PROXY_PREFIX, DEFAULT_API_URL } from "@/lib/api-base"

export const runtime = "nodejs"
export const dynamic = "force-dynamic"

const LOGIN_TIMEOUT_MS = 20_000
// La planificación ORS permite hasta 180 s desde el cliente.
const REQUEST_TIMEOUT_MS = 190_000
const transportHeaders = [
  "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
  "proxy-connection", "te", "trailer", "transfer-encoding", "upgrade",
  "host", "content-length", "expect",
]

function copyHeaders(source: Headers) {
  const headers = new Headers(source)
  for (const name of (source.get("connection") || "").split(",")) {
    if (/^[\w-]+$/.test(name.trim())) headers.delete(name.trim())
  }
  for (const name of transportHeaders) headers.delete(name)
  for (const name of Array.from(headers.keys())) {
    if (name.startsWith("x-middleware-")) headers.delete(name)
  }
  return headers
}

let warnedPublic = false

function targetFor(incoming: URL) {
  // Solo la configuración del servidor elige el origen. No resolver rutas del usuario como URLs.
  const target = new URL(process.env.API_PROXY_TARGET?.trim() ||
    process.env.NEXT_PUBLIC_API_URL?.trim() || DEFAULT_API_URL)
  if (!["http:", "https:"].includes(target.protocol) || target.username || target.password ||
      target.search || target.hash) {
    throw new Error("API_PROXY_TARGET inválido")
  }
  if (!warnedPublic && target.hostname === "api.quillotana.cl") {
    console.warn("[erp:api-upstream] Se usa DNS público. Verifique API_PROXY_TARGET en runtime.")
    warnedPublic = true
  }
  const basePath = target.pathname.replace(/\/+$/, "")
  target.pathname = basePath + (incoming.pathname.slice(BROWSER_API_PROXY_PREFIX.length) || "/")
  target.search = incoming.search
  return { target, basePath }
}

function responseHeaders(res: Response, target: URL, basePath: string) {
  const headers = copyHeaders(res.headers)
  // fetch de Node ya descomprime el cuerpo. Dejar que Next gestione el transporte.
  headers.delete("content-encoding")
  headers.set("cache-control", "private, no-store")
  const location = headers.get("location")
  if (location) {
    const redirect = new URL(location, target)
    // FastAPI normaliza algunas rutas con 307. El navegador nunca debe recibir el alias Docker.
    if (redirect.host === target.host) {
      const path = redirect.pathname.startsWith(basePath + "/")
        ? redirect.pathname.slice(basePath.length) : redirect.pathname
      headers.set("location", BROWSER_API_PROXY_PREFIX + path + redirect.search + redirect.hash)
    }
  }
  return headers
}

async function proxy(request: Request): Promise<Response> {
  const incoming = new URL(request.url)
  const login = incoming.pathname === BROWSER_API_PROXY_PREFIX + "/login"
  const timeout = AbortSignal.timeout(login ? LOGIN_TIMEOUT_MS : REQUEST_TIMEOUT_MS)
  let stage = "config"
  try {
    const { target, basePath } = targetFor(incoming)
    const headers = copyHeaders(request.headers)
    headers.set("accept-encoding", "identity")
    const options: RequestInit & { duplex: "half" } = {
      method: request.method,
      headers,
      body: request.body,
      duplex: "half",
      cache: "no-store",
      redirect: "manual",
      signal: AbortSignal.any([request.signal, timeout]),
    }
    // Una sola petición, también para login, cobros y cierres de camión.
    stage = "connect"
    const res = await fetch(target, options)
    return new Response(res.body, {
      status: res.status,
      headers: responseHeaders(res, target, basePath),
    })
  } catch (error) {
    if (request.signal.aborted) return new Response(null, { status: 499 })
    const err = error as { cause?: { code?: string }, code?: string }
    const code = err?.cause?.code || err?.code || ""
    const timedOut = timeout.aborted || /^(ETIMEDOUT|UND_ERR_\w+_TIMEOUT)$/.test(code)
    const kind = timedOut ? "timeout" : /^(EAI_AGAIN|ENOTFOUND)$/.test(code) ? "dns" : stage
    // Evitar URL, identificadores, credenciales, cabeceras y mensajes de excepción.
    console.error("[erp:api-upstream]", { method: request.method, login, kind })
    return Response.json(
      { detail: timedOut ? "El servidor tardó demasiado en responder." : "Servicio temporalmente no disponible." },
      { status: timedOut ? 504 : 503, headers: { "Cache-Control": "no-store" } },
    )
  }
}

export { proxy as GET, proxy as HEAD, proxy as POST, proxy as PUT, proxy as PATCH, proxy as DELETE, proxy as OPTIONS }
