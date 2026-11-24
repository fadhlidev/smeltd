"use client";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Play, Settings2, Square } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { toast } from "sonner";

import { Button } from "@/components/ui/button";
import { errorMessage } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { cancelRun, isFinished, type RunDetail, runQuery, startRun } from "./api";
import type { Breakpoint } from "./breakpoints";
import { useRunEvents } from "./events";
import { usePanelStore } from "./panel-store";
import { useResume } from "./paused-panel";
import { declaredParams, missingParams, paramValues } from "./params";
import { RunDialog } from "./run-dialog";
import { NO_SETTINGS, type RunSettings, useRunStore } from "./run-store";
import { duration, RunStatus } from "./run-status";

/** Props of {@link RunControls}. */
export type RunControlsProps = {
  /** Project file being edited; the run is recorded under it. */
  path: string;
  /** The text the file would hold now (unsaved edits included): what runs. */
  text: string;
  /** Why the definition can't run (its first error), or `null` when it can. */
  blocked: string | null;
  /** Where the run pauses; none by default. */
  breakpoints?: readonly Breakpoint[];
};

/**
 * Run and Stop for the file being edited, with the environment and
 * parameter values chosen in the run dialog (the gear, or Run itself when
 * a required value is missing), and the status of the last run, followed
 * over its events socket (polled when there is none). Runs what is on
 * screen, saved or not, from the file's folder, pausing at `breakpoints`:
 * then Resume shows and the run panel opens on what paused it.
 */
export function RunControls({ path, text, blocked, breakpoints = [] }: RunControlsProps) {
  const [dialog, setDialog] = useState(false);
  const settings = useRunStore((s) => s.settings[path] ?? NO_SETTINGS);
  const runId = useRunStore((s) => s.lastRun[path]);
  const params = useMemo(() => declaredParams(text), [text]);
  const start = useStart(path);
  const socket = useRunEvents(runId);
  const run = useQuery({ ...runQuery(runId ?? "", socket !== "open"), enabled: runId !== undefined });
  const live = run.data !== undefined && !isFinished(run.data.status);
  const paused = run.data?.status === "paused";
  const resume = useResume(runId);
  useEffect(() => {
    if (paused) usePanelStore.getState().show("paused");
  }, [paused]);
  const stop = useMutation({
    mutationFn: () => cancelRun(runId ?? ""),
    onSuccess: () => void run.refetch(),
    onError: (err) => toast.error(`Couldn't stop: ${errorMessage(err)}`),
  });

  /** Starts with `chosen`, remembering them for the next Run. */
  const runWith = (chosen: RunSettings) => {
    useRunStore.getState().choose(path, chosen);
    setDialog(false);
    const bps = breakpoints.length > 0 ? { breakpoints: [...breakpoints] } : {};
    start.mutate({ path, definition: text, env: chosen.env, params: paramValues(params, chosen.params), ...bps });
  };
  /** Runs at once, unless a required value is missing: then the dialog asks for it. */
  const onRun = () => (missingParams(params, settings.params).length > 0 ? setDialog(true) : runWith(settings));

  return (
    <>
      {run.data ? <RunStatus status={run.data.status} detail={statusDetail(run.data)} /> : null}
      {paused && (
        <Button size="sm" disabled={resume.isPending} onClick={() => resume.mutate()} title="Let the run go on to the next match">
          <Play /> Resume
        </Button>
      )}
      {live ? (
        <Button
          variant="outline"
          size="sm"
          disabled={stop.isPending || run.data?.status === "cancelling"}
          onClick={() => stop.mutate()}
          title="Stop the run"
        >
          <Square /> Stop
        </Button>
      ) : (
        <Button
          size="sm"
          disabled={blocked !== null || start.isPending}
          onClick={onRun}
          title={blocked ?? "Run what is on screen, saved or not"}
        >
          <Play /> Run
        </Button>
      )}
      <Button
        variant="ghost"
        size="icon-sm"
        aria-label="Run settings"
        title="Environment and parameters"
        onClick={() => setDialog(true)}
      >
        <Settings2 />
      </Button>
      <RunDialog open={dialog} onClose={() => setDialog(false)} params={params} initial={settings} onRun={runWith} />
    </>
  );
}

/** Starts a run of `path`'s text; the run becomes the file's last run. */
function useStart(path: string) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: startRun,
    onSuccess: (started) => {
      useRunStore.getState().started(path, started.run_id);
      void client.invalidateQueries({ queryKey: smeltdKeys.runs() });
    },
    onError: (err) => toast.error(`Couldn't run: ${errorMessage(err)}`),
  });
}

/** The tooltip of a run's status: where it is paused, why it failed, else how long it took. */
export function statusDetail(run: RunDetail): string | null {
  if (run.status === "paused" && run.paused) return `at ${run.paused.step}`;
  if (run.error) return run.error;
  const failed = run.steps.find((s) => s.status === "failed");
  if (failed) return failed.error ? `${failed.id}: ${failed.error.summary}` : `${failed.id} failed`;
  return typeof run.duration_ms === "number" ? duration(run.duration_ms) : null;
}
