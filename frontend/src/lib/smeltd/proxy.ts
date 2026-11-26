import "server-only";

import { smeltdApiUrl } from "@/lib/env";

/**
 * Request headers passed through to the backend. Others (cookies, host) stay in Studio.
 * The conditional ones carry the ETag a file change is based on, so edits made
 * by someone else in between fail instead of being overwritten.
 */
export const FORWARDED_HEADERS = [
  "content-type",
  "accept",
  "authorization",
  "if-match",
  "if-none-match",
] as const;

/**
 * Studio's own cookie holding the backend session token. It is `httpOnly`,
 * so browser code never sees the token; the proxy turns it into an
 * `Authorization` header.
 */
export const SESSION_COOKIE = "smeltd_session";

/** Response headers relayed back to the browser besides `content-type`: the file ETag. */
export const RELAYED_HEADERS = ["etag"] as const;

/** Upper bound for one proxied request; long runs report progress via WebSocket instead. */
const PROXY_TIMEOUT_MS = 30_000;

/** Upper bound for an import: converting a big upload takes longer, and the server bounds it itself. */
const IMPORT_TIMEOUT_MS = 120_000;

/** How long a proxied request to `path` may take: imports get longer than the rest. */
export function proxyTimeout(path: readonly string[]): number {
  return path[0] === "import" ? IMPORT_TIMEOUT_MS : PROXY_TIMEOUT_MS;
}

/**
 * True if any segment is `.` or `..`. `encodeURIComponent` leaves those unchanged and
 * URL parsing would collapse them, letting a request escape the `/api/v1` prefix.
 */
export function hasDotSegment(path: readonly string[]): boolean {
  return path.some((segment) => segment === "." || segment === "..");
}

/** Builds the backend URL for a proxied path, encoding each segment and keeping the query string. */
export function buildTargetUrl(base: string, path: readonly string[], search: string): URL {
  const target = new URL(`${base}/api/v1/${path.map(encodeURIComponent).join("/")}`);
  target.search = search;
  return target;
}

/** Copies only the allow-listed headers from the incoming request. */
export function pickForwardHeaders(source: Headers): Headers {
  const headers = new Headers();
  for (const name of FORWARDED_HEADERS) {
    const value = source.get(name);
    if (value) headers.set(name, value);
  }
  return headers;
}

/**
 * Response headers for the browser: the backend's `content-type` (JSON when it
 * sent none) plus the {@link RELAYED_HEADERS} it did send.
 */
export function pickRelayHeaders(source: Headers): Headers {
  const headers = new Headers({ "content-type": source.get("content-type") ?? "application/json" });
  for (const name of RELAYED_HEADERS) {
    const value = source.get(name);
    if (value) headers.set(name, value);
  }
  return headers;
}

/** Error envelope returned when the backend can't be reached (same shape as backend errors). */
export function unreachableResponse(): Response {
  return Response.json(
    { error: { code: "backend_unreachable", message: "smeltd API is not reachable" } },
    { status: 502 },
  );
}

/**
 * The headers sent to the backend: the allow-listed ones, plus the session
 * token from Studio's cookie as a bearer token when the request carries no
 * `Authorization` of its own (scripts may send an API token directly).
 */
export function backendHeaders(source: Headers, session?: string): Headers {
  const headers = pickForwardHeaders(source);
  if (session && !headers.has("authorization")) headers.set("authorization", `Bearer ${session}`);
  return headers;
}

/**
 * Forwards `req` to `SMELTD_API_URL/api/v1/<path>` and streams the response back,
 * signed in with `session` (the token in {@link SESSION_COOKIE}) if given.
 * Never throws: dot segments get a 400, and network failures and timeouts get a 502 envelope.
 */
export async function proxyToBackend(req: Request, path: readonly string[], session?: string): Promise<Response> {
  if (hasDotSegment(path)) {
    return Response.json(
      { error: { code: "invalid_path", message: "path segments `.` and `..` are not allowed" } },
      { status: 400 },
    );
  }
  const target = buildTargetUrl(smeltdApiUrl(), path, new URL(req.url).search);
  const hasBody = req.method !== "GET" && req.method !== "HEAD";
  try {
    const res = await fetch(target, {
      method: req.method,
      headers: backendHeaders(req.headers, session),
      body: hasBody ? await req.arrayBuffer() : undefined,
      signal: AbortSignal.timeout(proxyTimeout(path)),
    });
    return new Response(res.body, { status: res.status, headers: pickRelayHeaders(res.headers) });
  } catch {
    return unreachableResponse();
  }
}
