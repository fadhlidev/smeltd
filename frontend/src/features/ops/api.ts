/**
 * Operations dashboard API queries and pure formatting helpers.
 *
 * Reads `GET /ops/summary?days=N` through the shared axios client and TanStack
 * Query, keeping SLA KPIs, daily trends, top failures, and recent alerts fresh.
 */
import { queryOptions } from "@tanstack/react-query";
import { format, isValid, parseISO } from "date-fns";

import type { Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

/** Full operations summary payload returned by `GET /ops/summary`. */
export type OpsSummary = Schema<"OpsSummary">;

/** Top-level SLA KPIs returned by `GET /ops/summary`. */
export type OpsSla = Schema<"OpsSla">;

/** One calendar day in the daily trend series. */
export type DailyTrendPoint = Schema<"DailyTrendPoint">;

/** One failing definition entry in the top-failures table. */
export type TopFailure = Schema<"TopFailure">;

/** One fired alert event returned by `GET /ops/summary`. */
export type AlertEvent = Schema<"AlertEvent">;

/** Supported lookback windows in days for the Ops dashboard selector. */
export const OPS_WINDOWS = [7, 14, 30] as const;

/** A selectable lookback window in days. */
export type OpsWindow = (typeof OPS_WINDOWS)[number];

/** Polling interval while the Ops dashboard is open. */
export const OPS_POLL_MS = 15_000;

/**
 * Query options for `GET /ops/summary?days=<days>`.
 *
 * Refetches periodically so active runs, SLA rates, and newly fired alerts
 * stay current without manual reload.
 */
export function opsSummaryQuery(days: number) {
  return queryOptions({
    queryKey: smeltdKeys.opsSummary(days),
    queryFn: async ({ signal }) =>
      (await http.get<OpsSummary>("/ops/summary", { params: { days }, signal })).data,
    refetchInterval: OPS_POLL_MS,
  });
}

/**
 * Formats a duration in milliseconds into a compact human-readable label
 * (`0 ms`, `420 ms`, `1.5 s`, `2m 15s`).
 */
export function formatDuration(ms: number): string {
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const totalSec = ms / 1000;
  if (totalSec < 60) return `${totalSec.toFixed(1)} s`;
  const mins = Math.floor(totalSec / 60);
  const secs = Math.round(totalSec % 60);
  return `${mins}m ${secs}s`;
}

/** Formats a `0..100` percentage value with up to one decimal place. */
export function formatPercent(rate: number): string {
  return `${Number.isInteger(rate) ? rate : rate.toFixed(1)}%`;
}

/** Formats a `YYYY-MM-DD` UTC calendar date into a compact axis label (`6 Dec`). */
export function formatShortDate(isoDate: string): string {
  const parsed = parseISO(isoDate);
  return isValid(parsed) ? format(parsed, "d MMM") : isoDate;
}

/** Formats an RFC 3339 timestamp into a local date/time string (`6 Dec, 14:03`). */
export function formatAlertTime(rfc3339: string): string {
  const parsed = parseISO(rfc3339);
  return isValid(parsed) ? format(parsed, "d MMM, HH:mm") : rfc3339;
}
