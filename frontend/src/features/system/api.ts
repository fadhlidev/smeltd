import { queryOptions } from "@tanstack/react-query";

import type { Answer } from "@/lib/smeltd/api";
import { errorMessage, http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

/** Result of probing the backend: identity when reachable, short reason otherwise. */
export type BackendStatus = { ok: true; name: string; version: string } | { ok: false; error: string };

/** How often the status badge re-asks the backend. */
export const STATUS_REFRESH_MS = 10_000;

/**
 * Asks the backend who it is (`GET /version` through the proxy). Never rejects:
 * a failure becomes `{ ok: false }`, so the badge shows "offline" and keeps polling.
 */
export async function fetchBackendStatus(signal?: AbortSignal): Promise<BackendStatus> {
  try {
    const { data } = await http.get<Answer<"/version", "get">>("/version", { signal });
    return { ok: true, name: data.name, version: data.version };
  } catch (err) {
    return { ok: false, error: errorMessage(err) };
  }
}

/** Query for the engine status, refreshed every {@link STATUS_REFRESH_MS}. */
export const backendStatusQuery = queryOptions({
  queryKey: smeltdKeys.version(),
  queryFn: ({ signal }) => fetchBackendStatus(signal),
  refetchInterval: STATUS_REFRESH_MS,
});
