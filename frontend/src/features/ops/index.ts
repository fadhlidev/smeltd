/**
 * Public surface of the operations dashboard feature.
 */
export {
  OPS_POLL_MS,
  OPS_WINDOWS,
  formatAlertTime,
  formatDuration,
  formatPercent,
  formatShortDate,
  opsSummaryQuery,
  type AlertEvent,
  type DailyTrendPoint,
  type OpsSla,
  type OpsSummary,
  type OpsWindow,
  type TopFailure,
} from "./api";
export { OpsPage } from "./ops-page";
