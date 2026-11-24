/**
 * Runs through the engine API: start one (`POST /runs`), stop it
 * (`POST /runs/{id}/cancel`), resume it at a breakpoint
 * (`POST /runs/{id}/resume`), follow it (`GET /runs/{id}`), and the
 * environments a run can use (`GET /environments`).
 */
import { queryOptions } from "@tanstack/react-query";

import type { Answer, Body, Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import type { Breakpoint } from "./breakpoints";

/**
 * What a run is asked to do: the file, its draft text, the environment and
 * the parameter values and breakpoints (the API document types `params`
 * and `breakpoints` as bare objects).
 */
export type RunRequest = Omit<Body<"/runs", "post">, "params" | "breakpoints"> & {
  params?: Record<string, unknown>;
  breakpoints?: Breakpoint[];
};

/** Where a paused run stopped and the records that matched. */
export type RunPause = Schema<"Paused">;

/** A run with what every step did (`GET /runs/{id}`). */
export type RunDetail = Schema<"Detail">;

/** Statuses after which a run never changes again. */
const FINISHED = new Set(["succeeded", "failed", "cancelled", "timed_out", "error"]);

/** Whether a run in `status` has ended. */
export function isFinished(status: string): boolean {
  return FINISHED.has(status);
}

/** Starts a run; the answer comes before it ends (202). */
export async function startRun(body: RunRequest): Promise<Answer<"/runs", "post">> {
  return (await http.post<Answer<"/runs", "post">>("/runs", body)).data;
}

/**
 * Asks run `id` to stop. A run that ended meanwhile (409) is not an error:
 * it stopped either way.
 */
export async function cancelRun(id: string): Promise<void> {
  await http.post(`/runs/${encodeURIComponent(id)}/cancel`, undefined, {
    validateStatus: (s) => (s >= 200 && s < 300) || s === 409,
  });
}

/** Lets run `id`, paused at a breakpoint, go on; it may pause again at the next match. */
export async function resumeRun(id: string): Promise<void> {
  await http.post(`/runs/${encodeURIComponent(id)}/resume`);
}

/** How often a run that hasn't ended is read again. */
export const RUN_POLL_MS = 1000;

/**
 * Query for run `id`. With `poll`, read again every {@link RUN_POLL_MS}
 * until it ends: the fallback while no events socket feeds it.
 */
export function runQuery(id: string, poll = true) {
  return queryOptions({
    queryKey: smeltdKeys.run(id),
    queryFn: async ({ signal }) =>
      (await http.get<RunDetail>(`/runs/${encodeURIComponent(id)}`, { signal })).data,
    refetchInterval: (q) => (!poll || (q.state.data && isFinished(q.state.data.status)) ? false : RUN_POLL_MS),
  });
}

/** Names of the project's environments (`env/<name>.yaml`), sorted. */
export const environmentsQuery = queryOptions({
  queryKey: smeltdKeys.environments(),
  queryFn: async ({ signal }) =>
    (await http.get<Answer<"/environments", "get">>("/environments", { signal })).data.environments,
});
