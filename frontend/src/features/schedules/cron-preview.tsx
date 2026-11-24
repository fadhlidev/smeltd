"use client";

import { useQuery } from "@tanstack/react-query";
import { useDeferredValue } from "react";

import { Calendar } from "@/components/ui/calendar";
import { errorMessage } from "@/lib/smeltd/http";

import { previewQuery } from "./api";
import { describeCron, wallDay, wallTime } from "./describe";

/** Props of {@link CronPreview}. */
export type CronPreviewProps = {
  cron: string;
  timezone: string;
};

/**
 * What a pattern means and when it next fires. The plain-English line shows
 * as the user types; the fire times come from the engine (so DST and the
 * time zone match what the scheduler does), listed and marked on a calendar.
 * A pattern the engine refuses shows its reason instead.
 */
export function CronPreview({ cron, timezone }: CronPreviewProps) {
  const request = useDeferredValue({ cron: cron.trim(), timezone: timezone.trim() || null });
  const preview = useQuery(previewQuery(request));
  const text = describeCron(cron);
  const runs = preview.data?.next_runs ?? [];
  const days = runs.map(wallDay);

  return (
    <section aria-label="When it runs" className="flex flex-col gap-2 rounded-md border p-3 text-sm">
      <p className="font-medium">{text ?? "Not a cron pattern yet"}</p>
      {preview.isError ? (
        <p role="alert" className="text-destructive text-xs">
          {errorMessage(preview.error)}
        </p>
      ) : null}
      {runs.length > 0 ? (
        <div className="flex flex-wrap gap-4">
          <ol aria-label="Next runs" className="text-muted-foreground flex flex-col gap-0.5 text-xs">
            {runs.map((r) => (
              <li key={r}>{wallTime(r)}</li>
            ))}
          </ol>
          <Calendar mode="multiple" selected={days} defaultMonth={days[0]} key={runs[0]} className="rounded-md border" />
        </div>
      ) : null}
    </section>
  );
}

