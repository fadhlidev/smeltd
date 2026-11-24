import fc from "fast-check";
import { describe, expect, it } from "vitest";

import { declaredParams, missingParams, paramValues } from "./params";

/** A pipeline with `params` written under its `params:` key. */
const withParams = (params: string) => `apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nparams:\n${params}nodes: []\n`;

describe("declaredParams", () => {
  it("reads the full form and bare defaults, in file order", () => {
    const src = withParams(
      "  RUN_DATE:\n    type: date\n    required: true\n    description: Business date\n  GREETING: hello\n  LIMIT: { type: integer, default: 10 }\n  OPTS: { a: 1 }\n",
    );
    expect(declaredParams(src)).toEqual([
      { name: "RUN_DATE", type: "date", default: null, required: true, description: "Business date" },
      { name: "GREETING", type: "string", default: "hello", required: false, description: null },
      { name: "LIMIT", type: "integer", default: "10", required: false, description: null },
      { name: "OPTS", type: "string", default: '{"a":1}', required: false, description: null },
    ]);
  });

  it("gives none without params, for broken YAML, or for a non-mapping", () => {
    expect(declaredParams("apiVersion: smeltd/v1\nkind: Pipeline\n")).toEqual([]);
    expect(declaredParams("params: [a, b]\n")).toEqual([]);
    expect(declaredParams("params: {\n")).toEqual([]);
    expect(declaredParams("- a\n")).toEqual([]);
    expect(declaredParams("")).toEqual([]);
    expect(declaredParams("a: *x\n")).toEqual([]);
  });

  it("defaults the type to string and ignores a non-string description", () => {
    expect(declaredParams(withParams("  N: { default: 3, description: 7 }\n"))).toEqual([
      { name: "N", type: "string", default: "3", required: false, description: null },
    ]);
  });

  it("never throws, whatever the text", () => {
    fc.assert(fc.property(fc.string(), (s) => Array.isArray(declaredParams(s))));
  });
});

describe("paramValues and missingParams", () => {
  const params = declaredParams(withParams("  A: { required: true }\n  B: x\n  C: { required: true, default: 1 }\n"));

  it("sends only declared, non-blank values, as typed", () => {
    expect(paramValues(params, { A: " 5 ", B: "", GONE: "1" })).toEqual({ A: " 5 " });
    expect(paramValues(params, {})).toEqual({});
  });

  it("lists required parameters without a value or default", () => {
    expect(missingParams(params, {})).toEqual(["A"]);
    expect(missingParams(params, { A: "  " })).toEqual(["A"]);
    expect(missingParams(params, { A: "v" })).toEqual([]);
  });
});
