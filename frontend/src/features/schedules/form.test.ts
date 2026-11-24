import fc from "fast-check";
import { describe, expect, it } from "vitest";

import type { Schedule } from "./api";
import { describeCron, wallDay, wallTime } from "./describe";
import { DEFAULT_TZ, EMPTY_FORM, fromSchedule, nameProblem, parseParams, toSchedule } from "./form";

/** Text without line breaks, `=` or surrounding blanks: a value a parameter line keeps as is. */
const word = fc.stringMatching(/^[A-Za-z0-9_.:/-]{1,12}$/);

/** Any schedule the form can show, written the way {@link toSchedule} writes it. */
const schedule: fc.Arbitrary<Schedule> = fc
  .record(
    {
      path: word,
      cron: word,
      timezone: fc.constantFrom("Asia/Jakarta", "Europe/Berlin"),
      env: word,
      params: fc.dictionary(fc.stringMatching(/^[A-Za-z_][A-Za-z0-9_]{0,8}$/), word, { minKeys: 1 }),
      timeout: fc.constantFrom("30m", "2h"),
      enabled: fc.constant(false),
      overlap: fc.constant("queue" as const),
      misfire: fc.constant("skip" as const),
    },
    { requiredKeys: ["path", "cron"] },
  )
  .map((s) => s as Schedule);

describe("schedule form", () => {
  it("round-trips every schedule through the form", () => {
    fc.assert(
      fc.property(schedule, (s) => {
        expect(toSchedule(fromSchedule("n", s))).toEqual(s);
      }),
    );
  });

  it("leaves defaults and empty fields out", () => {
    expect(toSchedule({ ...EMPTY_FORM, path: " p.pipeline.yaml ", timezone: DEFAULT_TZ })).toEqual({
      path: "p.pipeline.yaml",
      cron: "0 2 * * *",
    });
    expect(toSchedule({ ...EMPTY_FORM, timezone: " ", params: "\n \n" })).toEqual({ path: "", cron: "0 2 * * *" });
    expect(fromSchedule("a", { path: "p", cron: "@daily" })).toEqual({ ...EMPTY_FORM, name: "a", path: "p", cron: "@daily" });
  });

  it("shows non-text parameter values as JSON", () => {
    expect(fromSchedule("a", { path: "p", cron: "c", params: { N: 3, F: true, S: "x" } }).params).toBe("N=3\nF=true\nS=x");
  });

  it("reads NAME=value lines and says which line is wrong", () => {
    expect(parseParams(" A = 1 \n\nB=x=y\nC=")).toEqual({ A: "1", B: "x=y", C: "" });
    expect(() => parseParams("A=1\nnope")).toThrow("Line 2");
    expect(() => parseParams("=1")).toThrow("Line 1");
    expect(() => toSchedule({ ...EMPTY_FORM, params: "bad" })).toThrow("Line 1");
  });

  it("checks names like the engine", () => {
    expect(nameProblem("")).toMatch(/name/);
    expect(nameProblem("-a")).toMatch(/letters/);
    expect(nameProblem("a.b")).toMatch(/letters/);
    expect(nameProblem("nightly_load-2")).toBeNull();
  });
});

describe("cron text", () => {
  it("describes patterns in plain English, null when unreadable", () => {
    expect(describeCron("0 2 * * *")).toBe("At 02:00");
    expect(describeCron("*/15 * * * *")).toBe("Every 15 minutes");
    expect(describeCron("  ")).toBeNull();
    expect(describeCron("61 * * * *")).toBeNull();
  });

  it("shows fire times on the schedule's own clock", () => {
    expect(wallTime("2026-11-25T02:00:00+07:00")).toBe("Wed 25 Nov 2026, 02:00");
    expect(wallTime("2026-11-25T23:30:00-05:00[America/New_York]")).toBe("Wed 25 Nov 2026, 23:30");
    const day = wallDay("2026-11-25T23:30:00-05:00");
    expect([day.getFullYear(), day.getMonth(), day.getDate(), day.getHours()]).toEqual([2026, 10, 25, 0]);
  });
});
