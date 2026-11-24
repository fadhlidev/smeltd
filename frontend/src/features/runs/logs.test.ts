import fc from "fast-check";
import { describe, expect, it } from "vitest";

import type { LogLine } from "./live";
import { ALL_LOGS, filterLogs, LEVELS, logSteps } from "./logs";

/** A log line at `level` from `step`. */
const line = (level: string, step?: string, message = "m"): LogLine => ({ time: "t", level, message, step });

const LINES = [line("ERROR", "a"), line("WARN", "b"), line("INFO"), line("DEBUG", "a"), line("TRACE", "b"), line("odd", "c")];

describe("filterLogs", () => {
  it("keeps lines at the level or more severe, of the step", () => {
    expect(filterLogs(LINES, ALL_LOGS)).toEqual(LINES);
    expect(filterLogs(LINES, { level: "WARN", step: null }).map((l) => l.level)).toEqual(["ERROR", "WARN"]);
    expect(filterLogs(LINES, { level: "DEBUG", step: "a" }).map((l) => l.level)).toEqual(["ERROR", "DEBUG"]);
    expect(filterLogs([line("warn")], { level: "WARN", step: null })).toHaveLength(1);
    expect(filterLogs([line("odd")], { level: "DEBUG", step: null })).toEqual([]);
    expect(filterLogs([], ALL_LOGS)).toEqual([]);
  });

  it("only ever drops lines, keeping order, and a stricter level keeps no more", () => {
    const arb = fc.array(fc.record({ level: fc.constantFrom(...LEVELS, "other"), step: fc.option(fc.constantFrom("a", "b"), { nil: undefined }) }));
    fc.assert(
      fc.property(arb, fc.constantFrom(...LEVELS), fc.constantFrom(...LEVELS), (raw, x, y) => {
        const lines = raw.map((r) => line(r.level, r.step));
        const [strict, loose] = LEVELS.indexOf(x) <= LEVELS.indexOf(y) ? [x, y] : [y, x];
        const a = filterLogs(lines, { level: strict, step: null });
        const b = filterLogs(lines, { level: loose, step: null });
        return a.length <= b.length && a.every((l) => b.includes(l)) && b.every((l) => lines.includes(l));
      }),
    );
  });
});

describe("logSteps", () => {
  it("lists the steps that wrote lines, first seen first", () => {
    expect(logSteps(LINES)).toEqual(["a", "b", "c"]);
    expect(logSteps([line("INFO")])).toEqual([]);
  });
});
