import { describe, expect, it } from "vitest";

import { firstError, problemsByStep, problemsOf, validationQuery } from "./validation";

describe("problemsOf", () => {
  it("turns each issue into a mark, detail after the summary", () => {
    expect(
      problemsOf({
        valid: false,
        name: "p",
        issues: [
          { severity: "error", summary: "Bad.", detail: "why", location: { line: 3, column: 2, step: "a" } },
          { severity: "warning", summary: "Odd." },
        ],
      }),
    ).toEqual([
      { line: 3, column: 2, severity: "error", message: "Bad.\nwhy" },
      { line: null, column: null, severity: "warning", message: "Odd." },
    ]);
  });

  it("has none before the first answer", () => {
    expect(problemsOf(undefined)).toEqual([]);
  });
});

describe("validationQuery", () => {
  it("keys by the text and never goes stale", () => {
    const q = validationQuery("kind: Pipeline");
    expect(q.queryKey).toEqual(["smeltd", "validation", "kind: Pipeline"]);
    expect(q.staleTime).toBe(Infinity);
  });
});

describe("firstError", () => {
  it("names the first error, ignoring warnings, or nothing", () => {
    const issues = [
      { severity: "warning" as const, summary: "w" },
      { severity: "error" as const, summary: "e1" },
      { severity: "error" as const, summary: "e2" },
    ];
    expect(firstError({ valid: false, name: "p", issues })).toBe("e1");
    expect(firstError({ valid: true, name: "p", issues: issues.slice(0, 1) })).toBeNull();
    expect(firstError(undefined)).toBeNull();
  });
});

describe("problemsByStep", () => {
  it("groups by step, errors first, leaving file-wide problems out", () => {
    const by = problemsByStep({
      valid: false,
      name: "p",
      issues: [
        { severity: "warning", summary: "Odd.", location: { step: "a" } },
        { severity: "error", summary: "Bad.", detail: "why", location: { line: 3, step: "a" } },
        { severity: "warning", summary: "Hm.", location: { step: "b" } },
        { severity: "error", summary: "File.", location: { line: 1 } },
        { severity: "error", summary: "Nowhere." },
      ],
    });
    expect([...by.keys()].sort()).toEqual(["a", "b"]);
    expect(by.get("a")).toEqual({ errors: 1, warnings: 1, messages: ["Bad.: why", "Odd."] });
    expect(by.get("b")).toEqual({ errors: 0, warnings: 1, messages: ["Hm."] });
  });

  it("is empty before the first answer and for a clean file", () => {
    expect(problemsByStep(undefined).size).toBe(0);
    expect(problemsByStep({ valid: true, issues: [] }).size).toBe(0);
  });
});
