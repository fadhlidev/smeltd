import { describe, expect, it } from "vitest";

import { listParams, localTime, nextPage, NO_FILTER, PAGE_SIZE, type RunSummary } from "./history";

/** `n` runs named `r0`, `r1`, ... */
function page(n: number): RunSummary[] {
  return Array.from({ length: n }, (_, i) => ({ run_id: `r${i}`, status: "succeeded", name: "p", kind: "pipeline", started_at: "t" }));
}

describe("listParams", () => {
  it("sends only the page size without a filter", () => {
    expect(listParams(NO_FILTER)).toEqual({ limit: PAGE_SIZE });
  });

  it("sends the set fields and where the page starts", () => {
    expect(listParams({ status: "failed", path: "p.pipeline.yaml", schedule: "nightly" }, "r9")).toEqual({
      limit: PAGE_SIZE,
      status: "failed",
      path: "p.pipeline.yaml",
      schedule: "nightly",
      before: "r9",
    });
    expect(listParams({ ...NO_FILTER, schedule: "n" })).toEqual({ limit: PAGE_SIZE, schedule: "n" });
  });
});

describe("nextPage", () => {
  it("starts after the last run of a full page", () => {
    expect(nextPage(page(PAGE_SIZE))).toBe(`r${PAGE_SIZE - 1}`);
  });

  it("ends after a short or empty page", () => {
    expect(nextPage(page(PAGE_SIZE - 1))).toBeUndefined();
    expect(nextPage([])).toBeUndefined();
  });
});

describe("localTime", () => {
  it("shows a time in the viewer's zone, to the second", () => {
    expect(localTime("2026-11-25T07:03:07Z")).toMatch(/^\d{1,2} (Nov|Dec) 2026, \d\d:\d\d:07$/);
  });

  it("keeps text that isn't a time", () => {
    expect(localTime("t")).toBe("t");
    expect(localTime("")).toBe("");
  });
});
