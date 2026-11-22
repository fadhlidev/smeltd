import "server-only";

import { smeltdApiUrl } from "@/lib/env";

import type { Schema } from "./api";

/** Result of probing the backend: identity when reachable, short reason otherwise. */
export type BackendStatus =
  | { ok: true; name: string; version: string }
  | { ok: false; error: string };

/** How long the status probe waits before treating the backend as offline. */
const STATUS_TIMEOUT_MS = 2000;

/**
 * Asks the smeltd binary who it is (`GET /api/v1/version`). Never throws: every
 * failure becomes `{ ok: false }` so the status badge can always render.
 */
export async function getBackendStatus(): Promise<BackendStatus> {
  try {
    const res = await fetch(`${smeltdApiUrl()}/api/v1/version`, {
      signal: AbortSignal.timeout(STATUS_TIMEOUT_MS),
    });
    if (!res.ok) return { ok: false, error: `HTTP ${res.status}` };
    const body = (await res.json()) as Schema<"Version">;
    return { ok: true, name: body.name, version: body.version };
  } catch (err) {
    return { ok: false, error: err instanceof Error ? err.message : "unreachable" };
  }
}
