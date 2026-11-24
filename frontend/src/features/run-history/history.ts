/**
 * The run history through the engine API: pages of past and current runs
 * (`GET /runs`, newest first, filtered by status, file and schedule), the
 * definition a run ran (`GET /runs/{id}/definition`), and running one
 * again (`POST /runs/{id}/rerun`).
 */
import { infiniteQueryOptions, queryOptions } from "@tanstack/react-query";
import { format, isValid, parseISO } from "date-fns";

import type { Answer, Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

/** One run as the list shows it. */
export type RunSummary = Schema<"Summary">;

/** Which runs the list keeps; `null` matches any. */
export type RunFilter = { status: string | null; path: string | null; schedule: string | null };

/** The filter that keeps every run. */
export const NO_FILTER: RunFilter = { status: null, path: null, schedule: null };

/** Statuses a run can have, with the words the filter shows. */
export const STATUSES: readonly { value: string; label: string }[] = [
  { value: "queued", label: "Queued" },
  { value: "running", label: "Running" },
  { value: "paused", label: "Paused" },
  { value: "succeeded", label: "Succeeded" },
  { value: "failed", label: "Failed" },
  { value: "cancelled", label: "Stopped" },
  { value: "timed_out", label: "Timed out" },
  { value: "error", label: "Couldn't run" },
];

/** Runs per page of the list. */
export const PAGE_SIZE = 50;

/** How often the list is read again (runs start and end on their own). */
export const LIST_POLL_MS = 5000;

/**
 * Query string of one page: the filter's set fields, the page size, and
 * `before` (the last run of the page above) for the pages after the first.
 */
export function listParams(filter: RunFilter, before?: string): Record<string, string | number> {
  const out: Record<string, string | number> = { limit: PAGE_SIZE };
  if (filter.status) out.status = filter.status;
  if (filter.path) out.path = filter.path;
  if (filter.schedule) out.schedule = filter.schedule;
  if (before) out.before = before;
  return out;
}

/** Where the page after `page` starts: its last run, or nothing when it wasn't full. */
export function nextPage(page: readonly RunSummary[]): string | undefined {
  return page.length < PAGE_SIZE ? undefined : page[page.length - 1].run_id;
}

/** The run history under `filter`, a page at a time, kept fresh while shown. */
export function runsQuery(filter: RunFilter) {
  return infiniteQueryOptions({
    queryKey: smeltdKeys.runList(filter),
    queryFn: async ({ pageParam, signal }) =>
      (await http.get<RunSummary[]>("/runs", { params: listParams(filter, pageParam), signal })).data,
    initialPageParam: undefined as string | undefined,
    getNextPageParam: nextPage,
    refetchInterval: LIST_POLL_MS,
  });
}

/**
 * Query for the definition text run `id` ran; `null` when it wasn't kept
 * (no run history on the server, or it was dropped by retention). Never
 * changes, so read once.
 */
export function definitionQuery(id: string) {
  return queryOptions({
    queryKey: smeltdKeys.runDefinition(id),
    queryFn: async ({ signal }) => {
      const res = await http.get<string>(`/runs/${encodeURIComponent(id)}/definition`, {
        signal,
        responseType: "text",
        validateStatus: (s) => (s >= 200 && s < 300) || s === 404,
      });
      return res.status === 404 ? null : res.data;
    },
    staleTime: Infinity,
  });
}

/** Starts run `id` again with what it was asked with; the answer comes before it ends (202). */
export async function rerunRun(id: string): Promise<Answer<"/runs/{id}/rerun", "post">> {
  return (await http.post<Answer<"/runs/{id}/rerun", "post">>(`/runs/${encodeURIComponent(id)}/rerun`)).data;
}

/** `rfc3339` in the viewer's time zone (`25 Nov 2026, 14:03:07`); the text as is when it isn't a time. */
export function localTime(rfc3339: string): string {
  const at = parseISO(rfc3339);
  return isValid(at) ? format(at, "d MMM yyyy, HH:mm:ss") : rfc3339;
}
