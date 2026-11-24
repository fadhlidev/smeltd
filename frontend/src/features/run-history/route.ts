/**
 * The Runs page's state lives in its URL, so a filtered list or an open run
 * can be bookmarked, shared, and left with Back: `?status=&path=&schedule=`
 * filter the list, `?run=<id>` opens one run.
 */
import { NO_FILTER, type RunFilter } from "./history";

/** Read-only view of the query string (what `useSearchParams` returns). */
export type QueryView = { get(name: string): string | null };

/** The list filter the query string asks for; empty values count as unset. */
export function filterFromQuery(query: QueryView): RunFilter {
  return {
    status: query.get("status") || null,
    path: query.get("path") || null,
    schedule: query.get("schedule") || null,
  };
}

/** The run the query string opens, if any. */
export function runFromQuery(query: QueryView): string | null {
  return query.get("run") || null;
}

/** URL of the list under `filter` (set fields only, in a fixed order). */
export function listHref(filter: RunFilter = NO_FILTER): string {
  const q = new URLSearchParams();
  if (filter.status) q.set("status", filter.status);
  if (filter.path) q.set("path", filter.path);
  if (filter.schedule) q.set("schedule", filter.schedule);
  const s = q.toString();
  return s ? `/runs?${s}` : "/runs";
}

/** URL of run `id`, keeping `filter` so Back to the list keeps it too. */
export function runHref(id: string, filter: RunFilter = NO_FILTER): string {
  const list = listHref(filter);
  return `${list}${list.includes("?") ? "&" : "?"}run=${encodeURIComponent(id)}`;
}
