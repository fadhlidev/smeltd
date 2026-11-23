import { describe, expect, it } from "vitest";

import { problemsOf, validationQuery } from "./validation";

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
