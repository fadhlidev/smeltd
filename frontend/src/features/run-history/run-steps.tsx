"use client";

/**
 * What each step of a run did: its status and record counts, live from the
 * events while the run goes and from the step reports once it ended, with
 * how long it took and why it failed.
 */
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { duration, type LiveRun, type RunDetail, type StepMetrics, stepMetrics } from "@/features/runs";

/** Words for a step's status. */
const STEP_WORD: Record<string, string> = {
  running: "Running",
  succeeded: "Succeeded",
  failed: "Failed",
  cancelled: "Stopped",
  skipped: "Skipped",
};

/** One row of the step table. */
export type StepRow = StepMetrics & { id: string; duration_ms: number | null; error: string | null };

/**
 * The rows to show: every step the events or reports know, in the order
 * they first appeared, with the report's duration and error once it ended.
 */
export function stepRows(run: RunDetail, live: LiveRun): StepRow[] {
  const reports = new Map(run.steps.map((s) => [s.id, s]));
  return [...stepMetrics(live, run)].map(([id, m]) => {
    const report = reports.get(id);
    return {
      id,
      ...m,
      duration_ms: report?.duration_ms ?? null,
      error: report?.error ? report.error.summary : null,
    };
  });
}

/** `n` with thousands separators. */
function count(n: number): string {
  return n.toLocaleString("en-US");
}

/** The step table of `run`; says so while no step has started. */
export function RunSteps({ run, live }: { run: RunDetail; live: LiveRun }) {
  const rows = stepRows(run, live);
  if (rows.length === 0) return <p className="text-sm text-muted-foreground">No step has started yet.</p>;
  return (
    <Table aria-label="Steps">
      <TableHeader>
        <TableRow>
          <TableHead>Step</TableHead>
          <TableHead>Status</TableHead>
          <TableHead className="text-right">In</TableHead>
          <TableHead className="text-right">Out</TableHead>
          <TableHead className="text-right">Rejected</TableHead>
          <TableHead className="text-right">Records/s</TableHead>
          <TableHead className="text-right">Took</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {rows.map((s) => (
          <TableRow key={s.id}>
            <TableCell className="font-mono">
              {s.id}
              {s.error && <div className="font-sans text-xs whitespace-normal text-destructive">{s.error}</div>}
            </TableCell>
            <TableCell>{STEP_WORD[s.status] ?? s.status}</TableCell>
            <TableCell className="text-right tabular-nums">{count(s.records_in)}</TableCell>
            <TableCell className="text-right tabular-nums">{count(s.records_out)}</TableCell>
            <TableCell className="text-right tabular-nums">{count(s.records_error)}</TableCell>
            <TableCell className="text-right tabular-nums">{count(s.records_per_sec)}</TableCell>
            <TableCell className="text-right tabular-nums">{s.duration_ms === null ? "…" : duration(s.duration_ms)}</TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}
