/**
 * Log lines of a run: the stored ones (`GET /runs/{id}/logs`) and the
 * level/step filter the log panel applies to them.
 */
import { queryOptions } from "@tanstack/react-query";

import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import type { LogLine } from "./live";

/** Levels, most severe first. */
export const LEVELS = ["ERROR", "WARN", "INFO", "DEBUG", "TRACE"] as const;

/** One of {@link LEVELS}. */
export type Level = (typeof LEVELS)[number];

/** What the panel keeps: lines at `level` or more severe, of `step` (`null`: any). */
export type LogFilter = { level: Level; step: string | null };

/** The filter that keeps everything. */
export const ALL_LOGS: LogFilter = { level: "TRACE", step: null };

/** Rank of `level` in {@link LEVELS}; an unknown level counts as `TRACE` (shown under "All" only). */
function rank(level: string): number {
  const i = (LEVELS as readonly string[]).indexOf(level.toUpperCase());
  return i < 0 ? LEVELS.length - 1 : i;
}

/** The lines `filter` keeps, in their order. */
export function filterLogs(lines: readonly LogLine[], filter: LogFilter): LogLine[] {
  const max = rank(filter.level);
  return lines.filter((l) => rank(l.level) <= max && (filter.step === null || l.step === filter.step));
}

/** The steps that wrote any of `lines`, in the order they first did. */
export function logSteps(lines: readonly LogLine[]): string[] {
  return [...new Set(lines.flatMap((l) => (l.step ? [l.step] : [])))];
}

/** Query for the stored log lines of run `id`, oldest first; read once it ended. */
export function runLogsQuery(id: string) {
  return queryOptions({
    queryKey: smeltdKeys.runLogs(id),
    queryFn: async ({ signal }) => (await http.get<LogLine[]>(`/runs/${encodeURIComponent(id)}/logs`, { signal })).data,
    staleTime: Infinity,
  });
}
