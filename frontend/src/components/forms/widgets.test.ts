import { describe, expect, it } from "vitest";

import { completionSchema, editedValue } from "./code-widget";
import { addName, inputValue } from "./pickers";

describe("editor values", () => {
  it("leaves an emptied optional key out, keeps a required one as empty text", () => {
    for (const f of [editedValue, inputValue]) {
      expect(f("", false)).toBeUndefined();
      expect(f("", undefined)).toBeUndefined();
      expect(f("", true)).toBe("");
      expect(f("x", false)).toBe("x");
    }
  });

  it("adds trimmed names, repeats allowed, blanks ignored", () => {
    expect(addName(["a"], " b ")).toEqual(["a", "b"]);
    expect(addName(["a"], "a")).toEqual(["a", "a"]);
    expect(addName(["a"], "  ")).toEqual(["a"]);
    expect(addName([], "")).toEqual([]);
  });

  it("completes expressions with fields and queries with tables", () => {
    const tables = { public: { orders: ["id"] } };
    expect(completionSchema(true, ["a", "b"], tables)).toEqual(["a", "b"]);
    expect(completionSchema(false, ["a"], tables)).toBe(tables);
  });
});
