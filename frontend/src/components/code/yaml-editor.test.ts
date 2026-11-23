import { Text } from "@uiw/react-codemirror";
import fc from "fast-check";
import { describe, expect, it } from "vitest";

import { toDiagnostics } from "./yaml-editor";

/** A three-line document. */
const DOC = Text.of(["kind: Pipeline", "name: x", ""]);

describe("toDiagnostics", () => {
  it("marks from the column to the end of the line", () => {
    const [d] = toDiagnostics(DOC, [{ line: 2, column: 7, severity: "error", message: "m" }]);
    expect(d).toEqual({ from: 21, to: 22, severity: "error", message: "m" });
  });

  it("marks the first line when the line is unknown, and the line start without a column", () => {
    const [d] = toDiagnostics(DOC, [{ line: null, column: null, severity: "warning", message: "w" }]);
    expect(d).toMatchObject({ from: 0, to: 14, severity: "warning" });
  });

  it("marks an empty line as a point", () => {
    const [d] = toDiagnostics(DOC, [{ line: 3, column: 4, severity: "error", message: "e" }]);
    expect(d).toMatchObject({ from: 23, to: 23 });
  });

  it("always lands inside the document, whatever the location", () => {
    fc.assert(
      fc.property(fc.option(fc.integer({ min: -5, max: 50 })), fc.option(fc.integer({ min: -5, max: 50 })), (line, column) => {
        const [d] = toDiagnostics(DOC, [{ line, column, severity: "error", message: "" }]);
        expect(d.from).toBeGreaterThanOrEqual(0);
        expect(d.to).toBeGreaterThanOrEqual(d.from);
        expect(d.to).toBeLessThanOrEqual(DOC.length);
      }),
    );
  });
});
