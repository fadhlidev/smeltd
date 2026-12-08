import axios from "axios";

/** Same-origin prefix of the smeltd HTTP API (`/api/v1`). */
export const API_BASE = "/api/v1";

/** Upper bound for one browser request; long runs report progress over WebSocket instead. */
export const HTTP_TIMEOUT_MS = 10_000;

/**
 * The one axios instance client components use. Because Studio is served from
 * the same origin as `smeltd serve` (or rewritten in `next dev`), requests hit
 * `/api/v1` directly with `httpOnly` session cookies and no CORS.
 */
export const http = axios.create({ baseURL: API_BASE, timeout: HTTP_TIMEOUT_MS, withCredentials: true });

/**
 * The body of an error answer as an object. Requests made with
 * `responseType: "text"` (file contents) get the error envelope as a string,
 * so that is parsed too; anything unparsable gives `undefined`.
 */
function errorBody(data: unknown): unknown {
  if (typeof data !== "string") return data;
  try {
    return JSON.parse(data);
  } catch {
    return undefined;
  }
}

/**
 * Turns any thrown value into a short message for the UI: the backend's
 * `{ error: { message } }` envelope when present, else the transport error.
 */
export function errorMessage(err: unknown): string {
  if (axios.isAxiosError(err)) {
    const data = errorBody(err.response?.data);
    const message = (data as { error?: { message?: unknown } } | undefined)?.error?.message;
    if (typeof message === "string" && message) return message;
    if (err.response) return `HTTP ${err.response.status}`;
  }
  return err instanceof Error ? err.message : "request failed";
}
