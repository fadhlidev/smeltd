/**
 * Schedules through the engine API: list them (`GET /schedules`), read one
 * with its ETag (`GET /schedules/{name}`), save (`PUT`) or delete it, and
 * preview when a cron pattern fires (`POST /schedules/preview`).
 */
import { queryOptions } from "@tanstack/react-query";

import type { Answer, Body, Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

/**
 * One schedule file (the API document types `params` as a bare object, so
 * it is widened here to the values a run takes).
 */
export type Schedule = Omit<Schema<"Schedule">, "params" | "enabled"> & {
  params?: Record<string, unknown>;
  enabled?: boolean;
};

/** One row of the schedule list: the schedule, its next fires and last outcome. */
export type ScheduleSummary = Schema<"ScheduleSummary">;

/** What a schedule last did. */
export type LastFire = Schema<"LastFire">;

/** What a pattern preview asks. */
export type PreviewRequest = Body<"/schedules/preview", "post">;

/** URL of the schedule `name`. */
function scheduleUrl(name: string): string {
  return `/schedules/${encodeURIComponent(name)}`;
}

/** The project's schedules, by name, with their next fires and last outcome. */
export const schedulesQuery = queryOptions({
  queryKey: smeltdKeys.schedules(),
  queryFn: async ({ signal }) =>
    (await http.get<Answer<"/schedules", "get">>("/schedules", { signal })).data.schedules,
  // Last outcomes change as the scheduler fires.
  refetchInterval: 10_000,
});

/** Query for the schedule `name` with its ETag and problems. */
export function scheduleQuery(name: string) {
  return queryOptions({
    queryKey: smeltdKeys.schedule(name),
    queryFn: async ({ signal }) =>
      (await http.get<Answer<"/schedules/{name}", "get">>(scheduleUrl(name), { signal })).data,
  });
}

/**
 * Saves `schedule` as `name`. With `etag` it replaces that revision
 * (`If-Match`); without one it only creates (a taken name answers 412).
 */
export async function saveSchedule(name: string, schedule: Schedule, etag: string | null) {
  const res = await http.put<Answer<"/schedules/{name}", "put">>(scheduleUrl(name), schedule, {
    headers: etag ? { "If-Match": etag } : { "If-None-Match": "*" },
  });
  return res.data;
}

/** Deletes the schedule `name` the user just confirmed, whatever its revision. */
export async function deleteSchedule(name: string): Promise<void> {
  await http.delete(scheduleUrl(name), { headers: { "If-Match": "*" } });
}

/** When a pattern fires, as the engine reads it (no file is written). */
export async function previewSchedule(body: PreviewRequest, signal?: AbortSignal) {
  return (await http.post<Answer<"/schedules/preview", "post">>("/schedules/preview", body, { signal })).data;
}

/** Query of {@link previewSchedule}; the request is the key, so another pattern is another answer. */
export function previewQuery(body: PreviewRequest) {
  return queryOptions({
    queryKey: smeltdKeys.schedulePreview(body),
    queryFn: ({ signal }) => previewSchedule(body, signal),
    enabled: body.cron.trim() !== "",
    retry: false,
  });
}
