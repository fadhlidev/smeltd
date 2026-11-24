import fc from "fast-check";
import { describe, expect, it } from "vitest";

import {
  applyEvent,
  EMPTY_LIVE,
  fromReport,
  LOG_KEEP,
  type LiveRun,
  parseEvent,
  payload,
  type RunEvent,
  type StepReport,
  stepMetrics,
  withPause,
} from "./live";

/** A finished step report with overrides. */
const report = (id: string, extra: Partial<StepReport> = {}): StepReport => ({
  id,
  type: "t",
  status: "succeeded",
  duration_ms: 1,
  records_in: 1,
  records_out: 2,
  records_error: 0,
  records_per_sec: 3,
  ...extra,
});

/** `events` folded from nothing. */
const fold = (events: RunEvent[]): LiveRun => events.reduce(applyEvent, EMPTY_LIVE);

describe("parseEvent", () => {
  it("accepts the socket's event types only", () => {
    expect(parseEvent('{"type":"step_started","id":"a"}')).toEqual({ type: "step_started", id: "a" });
    expect(parseEvent('{"type":"error","detail":"x"}')).toBeNull();
    expect(parseEvent('{"id":"a"}')).toBeNull();
    expect(parseEvent("null")).toBeNull();
    expect(parseEvent("not json")).toBeNull();
    expect(parseEvent(new ArrayBuffer(2))).toBeNull();
  });

  it("never throws, whatever arrives", () => {
    fc.assert(fc.property(fc.string(), (s) => parseEvent(s) === null || typeof parseEvent(s) === "object"));
  });
});

describe("applyEvent", () => {
  it("starts a step at zero, counts it live, then keeps its report", () => {
    const live = fold([
      { type: "step_started", id: "gen" },
      { type: "metrics", nodes: [{ id: "gen", records_in: 0, records_out: 5, records_error: 1, records_per_sec: 50 }] },
    ]);
    expect(live.steps.gen).toEqual({ status: "running", records_in: 0, records_out: 5, records_error: 1, records_per_sec: 50 });
    const ended = fold([
      { type: "step_started", id: "gen" },
      { type: "step_finished", step: report("gen") },
      { type: "metrics", nodes: [{ id: "gen", records_in: 9, records_out: 9, records_error: 9, records_per_sec: 9 }] },
    ]);
    expect(ended.steps.gen).toEqual(fromReport(report("gen")));
  });

  it("counts nodes it hasn't seen start, keeps log lines without the tag, and adds up misses", () => {
    const live = fold([
      { type: "metrics", nodes: [{ id: "x", records_in: 1, records_out: 1, records_error: 0, records_per_sec: 1 }] },
      { type: "log", time: "t", level: "INFO", message: "hi", step: "x" },
      { type: "lagged", missed: 2 },
      { type: "lagged", missed: 3 },
    ]);
    expect(live.steps.x.status).toBe("running");
    expect(live.logs).toEqual([{ time: "t", level: "INFO", message: "hi", step: "x" }]);
    expect(live.missed).toBe(5);
  });

  it("changes nothing on done, paused or resumed", () => {
    const live = fold([{ type: "step_started", id: "a" }]);
    const done = { type: "done", run_id: "r", status: "succeeded", name: "p", kind: "pipeline", started_at: "t", params: {}, steps: [] } as RunEvent;
    expect(applyEvent(live, done)).toBe(live);
    expect(applyEvent(live, { type: "paused", step: "a", matched: 1, columns: [], records: [] })).toBe(live);
    expect(applyEvent(live, { type: "resumed" })).toBe(live);
    expect(parseEvent('{"type":"resumed"}')).toEqual({ type: "resumed" });
  });

  it("keeps only the latest log lines", () => {
    const lines: RunEvent[] = Array.from({ length: LOG_KEEP + 5 }, (_, i) => ({ type: "log", time: "t", level: "INFO", message: `${i}` }));
    const live = fold(lines);
    expect(live.logs).toHaveLength(LOG_KEEP);
    expect(live.logs[0].message).toBe("5");
    expect(live.logs.at(-1)?.message).toBe(`${LOG_KEEP + 4}`);
  });
});

describe("withPause", () => {
  const run = { run_id: "r", status: "running", name: "p", kind: "pipeline", started_at: "t", params: {}, steps: [] };
  const pause = { step: "a", matched: 2, columns: [], records: [] };

  it("pauses a running run and lets it go on", () => {
    const paused = withPause(run, pause);
    expect(paused).toEqual({ ...run, status: "paused", paused: pause });
    expect(withPause(paused, null)).toEqual(run);
  });

  it("leaves a run that ended as it is", () => {
    const ended = { ...run, status: "cancelled" };
    expect(withPause(ended, pause)).toBe(ended);
    expect(withPause(ended, null)).toBe(ended);
  });
});

describe("payload and stepMetrics", () => {
  it("drops only the tag", () => {
    expect(payload({ type: "x", a: 1 })).toEqual({ a: 1 });
  });

  it("prefers the run's final step reports over live counters", () => {
    const live = fold([
      { type: "step_started", id: "a" },
      { type: "step_started", id: "b" },
    ]);
    const detail = { run_id: "r", status: "failed", name: "p", kind: "pipeline", started_at: "t", params: {}, steps: [report("a", { status: "failed" })] };
    const out = stepMetrics(live, detail);
    expect(out.get("a")?.status).toBe("failed");
    expect(out.get("b")?.status).toBe("running");
    expect(stepMetrics(undefined, undefined).size).toBe(0);
  });
});
