"use client";

/**
 * Daily run volume and p95 duration trend chart for the operations dashboard.
 */
import { useState } from "react";

import { BarChart3 } from "lucide-react";

import { Button } from "@/components/ui/button";
import { Empty, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";

import { formatDuration, formatShortDate, type DailyTrendPoint } from "./api";

/** Supported metric views for {@link TrendChart}. */
type TrendMetric = "runs" | "duration";

/** Props for {@link TrendChart}. */
export interface TrendChartProps {
  /** Chronological per-day trend buckets from `GET /ops/summary`. */
  points: readonly DailyTrendPoint[];
}

/** SVG coordinate constants for the responsive bar chart. */
const CHART_WIDTH = 640;
const CHART_HEIGHT = 160;
const BAR_TOP_PAD = 12;
const BAR_BOTTOM_PAD = 24;
const PLOT_HEIGHT = CHART_HEIGHT - BAR_TOP_PAD - BAR_BOTTOM_PAD;

/**
 * Renders daily succeeded/failed run volume or p95 duration trends using theme
 * CSS tokens (dark-mode safe, zero external chart bundle).
 */
export function TrendChart({ points }: TrendChartProps) {
  const [metric, setMetric] = useState<TrendMetric>("runs");
  const hasActivity = points.some((p) => p.total > 0);
  const maxRuns = Math.max(1, ...points.map((p) => p.total));
  const maxDuration = Math.max(1, ...points.map((p) => p.p95_duration_ms));
  const slotWidth = points.length > 0 ? CHART_WIDTH / points.length : CHART_WIDTH;
  const barWidth = Math.max(4, Math.min(28, slotWidth * 0.6));
  const labelStride = Math.max(1, Math.ceil(points.length / 7));

  return (
    <section aria-label="Daily trends" className="rounded-lg border bg-card p-4 text-card-foreground">
      <div className="mb-3 flex items-center justify-between gap-2">
        <h2 className="text-sm font-medium">Daily trend</h2>
        <div className="flex items-center gap-1" role="group" aria-label="Trend metric">
          <Button
            type="button"
            size="sm"
            variant={metric === "runs" ? "secondary" : "ghost"}
            onClick={() => setMetric("runs")}
          >
            Runs
          </Button>
          <Button
            type="button"
            size="sm"
            variant={metric === "duration" ? "secondary" : "ghost"}
            onClick={() => setMetric("duration")}
          >
            p95 duration
          </Button>
        </div>
      </div>

      {!hasActivity ? (
        <Empty className="py-6">
          <EmptyHeader>
            <EmptyMedia variant="icon">
              <BarChart3 />
            </EmptyMedia>
            <EmptyTitle>No runs in window</EmptyTitle>
          </EmptyHeader>
        </Empty>
      ) : (
        <svg
          role="img"
          aria-label={metric === "runs" ? "Daily runs chart" : "Daily p95 duration chart"}
          viewBox={`0 0 ${CHART_WIDTH} ${CHART_HEIGHT}`}
          className="h-44 w-full"
        >
          {points.map((point, index) => {
            const centerX = slotWidth * index + slotWidth / 2;
            const barX = centerX - barWidth / 2;
            const showLabel = index % labelStride === 0 || index === points.length - 1;

            if (metric === "duration") {
              const barH = (point.p95_duration_ms / maxDuration) * PLOT_HEIGHT;
              const barY = BAR_TOP_PAD + (PLOT_HEIGHT - barH);
              return (
                <g key={point.date}>
                  <title>
                    {`${point.date}: p95 ${formatDuration(point.p95_duration_ms)}, avg ${formatDuration(point.avg_duration_ms)}`}
                  </title>
                  <rect
                    x={barX}
                    y={barY}
                    width={barWidth}
                    height={Math.max(barH, point.total > 0 ? 2 : 0)}
                    rx={2}
                    className="fill-primary"
                  />
                  {showLabel && (
                    <text
                      x={centerX}
                      y={CHART_HEIGHT - 6}
                      textAnchor="middle"
                      className="fill-muted-foreground text-[10px]"
                    >
                      {formatShortDate(point.date)}
                    </text>
                  )}
                </g>
              );
            }

            const totalH = (point.total / maxRuns) * PLOT_HEIGHT;
            const failedH = (point.failed / maxRuns) * PLOT_HEIGHT;
            const okH = Math.max(0, totalH - failedH);
            const okY = BAR_TOP_PAD + (PLOT_HEIGHT - totalH);
            const failedY = BAR_TOP_PAD + (PLOT_HEIGHT - failedH);

            return (
              <g key={point.date}>
                <title>
                  {`${point.date}: ${point.succeeded} succeeded, ${point.failed} failed (${point.total} total)`}
                </title>
                {okH > 0 && (
                  <rect
                    x={barX}
                    y={okY}
                    width={barWidth}
                    height={okH}
                    rx={2}
                    className="fill-primary"
                  />
                )}
                {failedH > 0 && (
                  <rect
                    x={barX}
                    y={failedY}
                    width={barWidth}
                    height={failedH}
                    rx={2}
                    className="fill-destructive"
                  />
                )}
                {showLabel && (
                  <text
                    x={centerX}
                    y={CHART_HEIGHT - 6}
                    textAnchor="middle"
                    className="fill-muted-foreground text-[10px]"
                  >
                    {formatShortDate(point.date)}
                  </text>
                )}
              </g>
            );
          })}
        </svg>
      )}
    </section>
  );
}
