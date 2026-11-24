"use client";

/**
 * The paused tab of the run panel: where the run is held at a breakpoint
 * and the records that matched, with Resume.
 */
import { useMutation, useQuery } from "@tanstack/react-query";
import { Play } from "lucide-react";
import { toast } from "sonner";

import { Button } from "@/components/ui/button";
import { errorMessage } from "@/lib/smeltd/http";

import { resumeRun, runQuery } from "./api";
import { DataGrid, type GridRecord } from "./data-grid";

/**
 * Resumes run `runId`; the run detail is read again after. A failure
 * (the run ended or was resumed meanwhile) shows as a toast.
 */
export function useResume(runId: string | undefined) {
  const run = useQuery({ ...runQuery(runId ?? "", false), enabled: false });
  return useMutation({
    mutationFn: () => resumeRun(runId ?? ""),
    onSuccess: () => void run.refetch(),
    onError: (err) => toast.error(`Couldn't resume: ${errorMessage(err)}`),
  });
}

/** Where run `runId` is paused and the matching records; a hint when it isn't. */
export function PausedPanel({ runId }: { runId: string | undefined }) {
  // Reads what the run controls fetch or the socket writes.
  const { data: run } = useQuery({ ...runQuery(runId ?? "", false), enabled: false });
  const resume = useResume(runId);
  const pause = run?.status === "paused" ? run.paused : null;
  if (!pause) return <p className="p-3 text-sm text-muted-foreground">The run isn&apos;t paused.</p>;
  const port = pause.port ? ` (${pause.port})` : "";
  const shown = pause.records.length < pause.matched ? `, first ${pause.records.length} shown` : "";
  return (
    <div className="flex h-full min-h-0 flex-col">
      <div className="flex flex-none items-center gap-3 border-b px-2 py-1 text-xs">
        <span>
          Paused at {pause.step}
          {port}: {pause.matched} matching record{pause.matched === 1 ? "" : "s"}
          {shown}
        </span>
        <Button size="xs" disabled={resume.isPending} onClick={() => resume.mutate()}>
          <Play /> Resume
        </Button>
      </div>
      <div className="min-h-0 flex-1">
        <DataGrid label={`Records at ${pause.step}`} columns={pause.columns} records={pause.records as GridRecord[]} />
      </div>
    </div>
  );
}
