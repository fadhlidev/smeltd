import { QueryClient, environmentManager } from "@tanstack/react-query";

/** How long fetched data counts as fresh; keeps SSR-prefetched data from refetching at once. */
export const STALE_TIME_MS = 30_000;

/** Builds a QueryClient with Studio's defaults (stale time, one retry). */
export function makeQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: { queries: { staleTime: STALE_TIME_MS, retry: 1 } },
  });
}

/** The browser's single client, made on first use. */
let browserClient: QueryClient | undefined;

/**
 * Returns the QueryClient to use: a new one per call on the server (no data shared
 * between requests), one singleton in the browser (survives React suspending the
 * first render).
 */
export function getQueryClient(): QueryClient {
  if (environmentManager.isServer()) return makeQueryClient();
  browserClient ??= makeQueryClient();
  return browserClient;
}
