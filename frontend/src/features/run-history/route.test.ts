import { describe, expect, it } from "vitest";

import { NO_FILTER, type RunFilter } from "./history";
import { filterFromQuery, listHref, runFromQuery, runHref } from "./route";

/** The query string of `href` as the page reads it. */
function query(href: string) {
  return new URLSearchParams(href.split("?")[1] ?? "");
}

/** Every filter built from a few values per field, unset included. */
function filters(): RunFilter[] {
  const out: RunFilter[] = [];
  for (const status of [null, "failed", "timed_out"])
    for (const path of [null, "p.pipeline.yaml", "dir/a b&c.workflow.yaml"])
      for (const schedule of [null, "nightly", "x=y?"]) out.push({ status, path, schedule });
  return out;
}

describe("listHref / filterFromQuery", () => {
  it("is plain /runs without a filter", () => {
    expect(listHref()).toBe("/runs");
    expect(listHref(NO_FILTER)).toBe("/runs");
  });

  it("round-trips every filter through the URL", () => {
    for (const f of filters()) expect(filterFromQuery(query(listHref(f)))).toEqual(f);
  });

  it("treats empty values as unset", () => {
    expect(filterFromQuery(new URLSearchParams("status=&path=&schedule="))).toEqual(NO_FILTER);
  });
});

describe("runHref / runFromQuery", () => {
  it("round-trips the run id and keeps the filter", () => {
    for (const f of filters())
      for (const id of ["r1", "a/b?c"]) {
        const q = query(runHref(id, f));
        expect(runFromQuery(q)).toBe(id);
        expect(filterFromQuery(q)).toEqual(f);
      }
  });

  it("opens no run without ?run", () => {
    expect(runFromQuery(new URLSearchParams("status=failed"))).toBeNull();
    expect(runFromQuery(new URLSearchParams("run="))).toBeNull();
    expect(runHref("r1")).toBe("/runs?run=r1");
  });
});
