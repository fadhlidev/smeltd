import fc from "fast-check";
import { describe, expect, it } from "vitest";

import {
  activeBreakpoints,
  BREAK_OPS,
  type BreakOp,
  type Breakpoint,
  describeBreakpoint,
  readBreakpoint,
  takesNoValue,
  valueText,
} from "./breakpoints";

describe("readBreakpoint", () => {
  it("reads numbers and booleans as such, anything else as text", () => {
    expect(readBreakpoint("s", " age ", "gt", "100")).toEqual({ step: "s", condition: { field: "age", op: "gt", value: 100 } });
    expect(readBreakpoint("s", "x", "eq", "-1.5")?.condition.value).toBe(-1.5);
    expect(readBreakpoint("s", "x", "eq", "true")?.condition.value).toBe(true);
    expect(readBreakpoint("s", "x", "eq", "false")?.condition.value).toBe(false);
    expect(readBreakpoint("s", "x", "contains", " bob ")?.condition.value).toBe("bob");
    expect(readBreakpoint("s", "x", "eq", "12a")?.condition.value).toBe("12a");
  });

  it("splits a list for in, and drops the value of the empty tests", () => {
    expect(readBreakpoint("s", "c", "in", "a, 2, ,b")?.condition.value).toEqual(["a", 2, "b"]);
    expect(readBreakpoint("s", "c", "is_null", "ignored")).toEqual({ step: "s", condition: { field: "c", op: "is_null" } });
  });

  it("is null without a field", () => {
    expect(readBreakpoint("s", "  ", "eq", "1")).toBeNull();
  });
});

describe("describeBreakpoint and valueText", () => {
  it("say the condition in words", () => {
    const bp = (op: BreakOp, value?: Breakpoint["condition"]["value"]): Breakpoint => ({ step: "s", condition: { field: "age", op, value } });
    expect(describeBreakpoint(bp("gt", 100))).toBe("age > 100");
    expect(describeBreakpoint(bp("in", ["a", 1]))).toBe("age in [a, 1]");
    expect(describeBreakpoint(bp("is_not_null"))).toBe("age is not empty");
    expect(describeBreakpoint(bp("eq"))).toBe("age = ");
    expect(valueText(bp("in", ["a", 1]))).toBe("a, 1");
    expect(valueText(bp("is_null"))).toBe("");
    expect(valueText(bp("eq", true))).toBe("true");
  });

  it("round-trip: the text a breakpoint shows reads back into the same breakpoint", () => {
    const word = fc.stringMatching(/^[a-z][a-z0-9_]{0,8}$/);
    const value = fc.oneof(word, fc.integer({ min: -1000, max: 1000 }), fc.boolean());
    fc.assert(
      fc.property(word, fc.constantFrom(...BREAK_OPS), value, fc.array(value, { minLength: 1, maxLength: 4 }), (field, op, one, many) => {
        const v = takesNoValue(op) ? undefined : op === "in" ? many : one;
        const bp: Breakpoint = { step: "s", condition: v === undefined ? { field, op } : { field, op, value: v } };
        expect(readBreakpoint("s", field, op, valueText(bp))).toEqual(bp);
      }),
    );
  });
});

describe("activeBreakpoints", () => {
  it("keeps the breakpoints of steps still there, in step order; none for a workflow", () => {
    const a: Breakpoint = { step: "a", condition: { field: "x", op: "is_null" } };
    const b: Breakpoint = { step: "b", condition: { field: "x", op: "is_null" } };
    expect(activeBreakpoints({ b, a, gone: { ...a, step: "gone" } }, ["a", "b", "c"])).toEqual([a, b]);
    expect(activeBreakpoints({ a }, null)).toEqual([]);
    expect(activeBreakpoints(undefined, ["a"])).toEqual([]);
  });
});
