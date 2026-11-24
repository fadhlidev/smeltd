/**
 * What a run's live events (`WS /runs/{id}/events`) told so far, folded
 * into one value: each step's status and record counters, the latest log
 * lines, and how many events a slow socket missed. Pure, so the socket
 * hook only parses and stores.
 */
import type { Schema } from "@/lib/smeltd/api";

/** A step report, as `step_finished` and the run detail carry it. */
export type StepReport = Schema<"StepReport">;
/** A log line of the run. */
export type LogLine = Schema<"LogLine">;
/** Live counters of one pipeline node (`metrics`; the socket isn't in the API document). */
export type NodeMetrics = {
  id: string;
  records_in: number;
  records_out: number;
  records_error: number;
  /** Since the previous metrics event. */
  records_per_sec: number;
};
/** The finished run, as `done` (and `GET /runs/{id}`) carry it. */
export type DoneDetail = Schema<"Detail">;

/**
 * `run` after a `paused` (`pause` set) or `resumed` (`null`) event: the
 * status and the pause as `GET /runs/{id}` would now answer. A run that
 * already ended stays as it is (a late event doesn't revive it).
 */
export function withPause(run: DoneDetail, pause: Schema<"Paused"> | null): DoneDetail {
  if (run.status !== "running" && run.status !== "paused") return run;
  if (pause) return { ...run, status: "paused", paused: pause };
  const out = { ...run, status: "running" };
  delete out.paused;
  return out;
}

/** One event of the socket. */
export type RunEvent =
  | { type: "step_started"; id: string }
  | { type: "step_finished"; step: StepReport }
  | { type: "metrics"; nodes: NodeMetrics[] }
  | ({ type: "log" } & LogLine)
  | ({ type: "paused" } & Schema<"Paused">)
  | { type: "resumed" }
  | { type: "lagged"; missed: number }
  | ({ type: "done" } & DoneDetail);

/** A step's state while (and after) the run goes: running, or how it ended. */
export type StepMetrics = {
  status: "running" | StepReport["status"];
  records_in: number;
  records_out: number;
  records_error: number;
  records_per_sec: number;
};

/** Everything the live events told. */
export type LiveRun = {
  /** By step id. */
  steps: Readonly<Record<string, StepMetrics>>;
  /** Latest log lines, oldest first, at most {@link LOG_KEEP}. */
  logs: readonly LogLine[];
  /** Events the socket missed for being slow. */
  missed: number;
};

/** Most log lines kept, as the server keeps for late watchers. */
export const LOG_KEEP = 1000;

/** Nothing told yet. */
export const EMPTY_LIVE: LiveRun = { steps: {}, logs: [], missed: 0 };

/** `event` without its `type` tag: the payload as the API describes it. */
export function payload<T extends { type: string }>(event: T): Omit<T, "type"> {
  const out: Partial<T> = { ...event };
  delete out.type;
  return out as Omit<T, "type">;
}

/** Event types {@link parseEvent} accepts. */
const TYPES = new Set(["step_started", "step_finished", "metrics", "log", "paused", "resumed", "lagged", "done"]);

/** One socket message as an event; `null` for anything else (not JSON, unknown type). */
export function parseEvent(data: unknown): RunEvent | null {
  if (typeof data !== "string") return null;
  try {
    const v: unknown = JSON.parse(data);
    return typeof v === "object" && v !== null && TYPES.has((v as { type?: string }).type ?? "") ? (v as RunEvent) : null;
  } catch {
    return null;
  }
}

/** A step's metrics from its report. */
export function fromReport(r: StepReport): StepMetrics {
  return {
    status: r.status,
    records_in: r.records_in,
    records_out: r.records_out,
    records_error: r.records_error,
    records_per_sec: r.records_per_sec,
  };
}

/** Zero counters of a step that just started. */
const STARTED: StepMetrics = { status: "running", records_in: 0, records_out: 0, records_error: 0, records_per_sec: 0 };

/**
 * `live` after `event`. Counters of a step that already ended stay as its
 * report says (a late `metrics` doesn't revive it); `done`, `paused` and
 * `resumed` change nothing here: the run detail carries them.
 */
export function applyEvent(live: LiveRun, event: RunEvent): LiveRun {
  switch (event.type) {
    case "step_started":
      return { ...live, steps: { ...live.steps, [event.id]: STARTED } };
    case "step_finished":
      return { ...live, steps: { ...live.steps, [event.step.id]: fromReport(event.step) } };
    case "metrics": {
      const steps = { ...live.steps };
      for (const { id, ...counters } of event.nodes) {
        if (steps[id] && steps[id].status !== "running") continue;
        steps[id] = { status: "running", ...counters };
      }
      return { ...live, steps };
    }
    case "log": {
      const line = payload(event);
      const logs = live.logs.length >= LOG_KEEP ? live.logs.slice(live.logs.length - LOG_KEEP + 1) : live.logs;
      return { ...live, logs: [...logs, line] };
    }
    case "lagged":
      return { ...live, missed: live.missed + event.missed };
    case "paused":
    case "resumed":
    case "done":
      return live;
  }
}

/**
 * The step metrics to draw: what the events told, overridden by the step
 * reports of the run detail once it ended (the final, exact counts).
 */
export function stepMetrics(live: LiveRun | undefined, detail: DoneDetail | undefined): ReadonlyMap<string, StepMetrics> {
  const out = new Map(Object.entries(live?.steps ?? {}));
  for (const step of detail?.steps ?? []) out.set(step.id, fromReport(step));
  return out;
}
