import "server-only";

/** Backend URL used when `SMELTD_API_URL` is unset (native dev default). */
export const DEFAULT_SMELTD_API_URL = "http://127.0.0.1:8080";

/**
 * Base URL of the smeltd API, without trailing slashes.
 * Read at request time (not inlined at build) so one container image works against
 * any backend: set `SMELTD_API_URL` when starting the container.
 */
export function smeltdApiUrl(): string {
  return (process.env.SMELTD_API_URL || DEFAULT_SMELTD_API_URL).replace(/\/+$/, "");
}

/**
 * Base URL of the smeltd API as the browser reaches it (`SMELTD_PUBLIC_API_URL`),
 * without trailing slashes, or `null` when unset. Live run events need it:
 * they are a WebSocket, which the same-origin proxy can't carry. Without it,
 * Studio follows runs by polling instead.
 */
export function smeltdPublicApiUrl(): string | null {
  return process.env.SMELTD_PUBLIC_API_URL?.replace(/\/+$/, "") || null;
}
