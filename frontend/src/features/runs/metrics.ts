"use client";

/**
 * Per-step metrics of the run last started from a file, for the canvas
 * overlay: live counters from the events socket while it runs, the step
 * reports once it ended.
 */
import { useQuery } from "@tanstack/react-query";
import { useMemo } from "react";

import { runQuery } from "./api";
import { useLiveRun } from "./events";
import { type StepMetrics, stepMetrics } from "./live";
import { useRunStore } from "./run-store";

/** Metrics by step id of the last run of `path`; empty before any run. */
export function useStepMetrics(path: string): ReadonlyMap<string, StepMetrics> {
  const runId = useRunStore((s) => s.lastRun[path]);
  const live = useLiveRun(runId);
  // Reads what the run controls fetch or the socket writes; fetches nothing itself.
  const { data } = useQuery({ ...runQuery(runId ?? "", false), enabled: false });
  return useMemo(() => (runId === undefined ? new Map() : stepMetrics(live, data)), [runId, live, data]);
}
