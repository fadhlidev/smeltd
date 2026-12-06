"use client";

/**
 * Top-level SLA KPI cards for the operations dashboard.
 */
import { Activity, AlertTriangle, CheckCircle2, Clock } from "lucide-react";

import { formatDuration, formatPercent, type OpsSla } from "./api";

/** Props for {@link SlaCards}. */
export interface SlaCardsProps {
  /** Aggregated SLA metrics for the selected lookback window. */
  sla: OpsSla;
}

/** Displays the four headline operational metrics: SLA, duration, active runs, and alerts. */
export function SlaCards({ sla }: SlaCardsProps) {
  const slaTone = sla.success_rate < 95 ? "text-destructive" : "text-foreground";
  const alertTone = sla.alert_count > 0 ? "text-destructive" : "text-foreground";

  return (
    <section aria-label="SLA metrics" className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
      <div className="rounded-lg border bg-card p-4 text-card-foreground">
        <div className="flex items-center justify-between text-xs font-medium text-muted-foreground">
          <span>Success rate</span>
          <CheckCircle2 className="size-4" aria-hidden="true" />
        </div>
        <p className={`mt-2 text-2xl font-semibold tabular-nums ${slaTone}`}>
          {formatPercent(sla.success_rate)}
        </p>
        <p className="mt-1 text-xs text-muted-foreground tabular-nums">
          {sla.succeeded} / {sla.total_runs} runs
        </p>
      </div>

      <div className="rounded-lg border bg-card p-4 text-card-foreground">
        <div className="flex items-center justify-between text-xs font-medium text-muted-foreground">
          <span>Duration</span>
          <Clock className="size-4" aria-hidden="true" />
        </div>
        <p className="mt-2 text-2xl font-semibold tabular-nums">
          {formatDuration(sla.p50_duration_ms)}
        </p>
        <p className="mt-1 text-xs text-muted-foreground tabular-nums">
          p95 {formatDuration(sla.p95_duration_ms)}
        </p>
      </div>

      <div className="rounded-lg border bg-card p-4 text-card-foreground">
        <div className="flex items-center justify-between text-xs font-medium text-muted-foreground">
          <span>Active runs</span>
          <Activity className="size-4" aria-hidden="true" />
        </div>
        <p className="mt-2 text-2xl font-semibold tabular-nums">{sla.active_runs}</p>
        <p className="mt-1 text-xs text-muted-foreground tabular-nums">
          {sla.failed} failed
        </p>
      </div>

      <div className="rounded-lg border bg-card p-4 text-card-foreground">
        <div className="flex items-center justify-between text-xs font-medium text-muted-foreground">
          <span>Alerts</span>
          <AlertTriangle className="size-4" aria-hidden="true" />
        </div>
        <p className={`mt-2 text-2xl font-semibold tabular-nums ${alertTone}`}>
          {sla.alert_count}
        </p>
        <p className="mt-1 text-xs text-muted-foreground tabular-nums">
          {sla.cancelled} cancelled
        </p>
      </div>
    </section>
  );
}
