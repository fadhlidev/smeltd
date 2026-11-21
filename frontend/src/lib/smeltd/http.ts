import axios from "axios";

/** Same-origin prefix of the Studio proxy that forwards to `SMELTD_API_URL/api/v1`. */
export const API_BASE = "/api/smeltd";

/** Upper bound for one browser request; long runs report progress over WebSocket instead. */
export const HTTP_TIMEOUT_MS = 10_000;

/**
 * The one axios instance client components use. It talks to the same-origin proxy,
 * so the backend URL never reaches the browser and no CORS is needed.
 */
export const http = axios.create({ baseURL: API_BASE, timeout: HTTP_TIMEOUT_MS });

/**
 * Turns any thrown value into a short message for the UI: the backend's
 * `{ error: { message } }` envelope when present, else the transport error.
 */
export function errorMessage(err: unknown): string {
  if (axios.isAxiosError(err)) {
    const data: unknown = err.response?.data;
    const message = (data as { error?: { message?: unknown } } | undefined)?.error?.message;
    if (typeof message === "string" && message) return message;
    if (err.response) return `HTTP ${err.response.status}`;
  }
  return err instanceof Error ? err.message : "request failed";
}
