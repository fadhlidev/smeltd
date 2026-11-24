"use client";

/**
 * The log tab of the run panel: the last run's log lines, live from its
 * events while it runs and the stored ones once it ended, filtered by
 * level and step.
 */
import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";

import { Label } from "@/components/ui/label";
import { NativeSelect, NativeSelectOption } from "@/components/ui/native-select";

import { isFinished, runQuery } from "./api";
import { DataGrid, type GridColumn } from "./data-grid";
import { useLiveRun } from "./events";
import { ALL_LOGS, filterLogs, LEVELS, type Level, type LogFilter, logSteps, runLogsQuery } from "./logs";

/** Columns of the log grid. */
const LOG_COLUMNS: GridColumn[] = [{ name: "time" }, { name: "level" }, { name: "step" }, { name: "message" }];

/** The log lines of run `runId` (none yet: says so), with the level and step filters. */
export function LogPanel({ runId }: { runId: string | undefined }) {
  const [filter, setFilter] = useState<LogFilter>(ALL_LOGS);
  const live = useLiveRun(runId);
  // Reads what the run controls fetch or the socket writes.
  const { data: run } = useQuery({ ...runQuery(runId ?? "", false), enabled: false });
  const ended = run !== undefined && isFinished(run.status);
  const stored = useQuery({ ...runLogsQuery(runId ?? ""), enabled: runId !== undefined && ended });
  const lines = ended && stored.data ? stored.data : live.logs;
  const steps = useMemo(() => logSteps(lines), [lines]);
  const shown = useMemo(() => filterLogs(lines, filter), [lines, filter]);

  if (runId === undefined) return <p className="p-3 text-sm text-muted-foreground">Run the file to see its log here.</p>;
  return (
    <div className="flex h-full min-h-0 flex-col">
      <div className="flex flex-none items-center gap-3 border-b px-2 py-1 text-xs">
        <Label htmlFor="log-level">Level</Label>
        <NativeSelect id="log-level" size="sm" value={filter.level} onChange={(e) => setFilter({ ...filter, level: e.target.value as Level })}>
          {LEVELS.map((l) => (
            <NativeSelectOption key={l} value={l}>
              {l === "TRACE" ? "All" : `${l} and above`}
            </NativeSelectOption>
          ))}
        </NativeSelect>
        <Label htmlFor="log-step">Step</Label>
        <NativeSelect id="log-step" size="sm" value={filter.step ?? ""} onChange={(e) => setFilter({ ...filter, step: e.target.value || null })}>
          <NativeSelectOption value="">Any</NativeSelectOption>
          {steps.map((s) => (
            <NativeSelectOption key={s} value={s}>
              {s}
            </NativeSelectOption>
          ))}
        </NativeSelect>
        <span className="flex-1" />
        {!ended && live.missed > 0 && <span className="text-muted-foreground">{live.missed} events missed</span>}
        <span className="text-muted-foreground">
          {shown.length} of {lines.length} lines
        </span>
      </div>
      <div className="min-h-0 flex-1">
        <DataGrid label="Run log" columns={LOG_COLUMNS} records={shown} />
      </div>
    </div>
  );
}
