import { describe, expect, it } from "vitest";

import type { RJSFSchema } from "@rjsf/utils";

import { contextOf, EMPTY_CONTEXT } from "./form-context";
import { configValidator, NUMBER_FORMATS } from "./validator";

/** A draft 2020-12 schema as the engine writes it: `$defs`, number formats, `oneOf` of consts. */
const SCHEMA: RJSFSchema = {
  $schema: "https://json-schema.org/draft/2020-12/schema",
  type: "object",
  additionalProperties: false,
  $defs: { Order: { oneOf: [{ const: "ascending" }, { const: "descending" }] } },
  properties: {
    port: { type: ["integer", "null"], format: "uint16", minimum: 0, maximum: 65535 },
    order: { $ref: "#/$defs/Order" },
  },
  required: ["order"],
};

describe("configValidator", () => {
  it("accepts a valid config of a draft 2020-12 schema", () => {
    expect(configValidator.validateFormData({ port: 5432, order: "ascending" }, SCHEMA).errors).toEqual([]);
  });

  it("reports every problem: range, missing key, unknown key, wrong choice", () => {
    const { errors } = configValidator.validateFormData({ port: 70000, extra: 1 }, SCHEMA);
    const names = errors.map((e) => e.name).sort();
    expect(names).toEqual(expect.arrayContaining(["additionalProperties", "maximum", "required"]));
    expect(configValidator.validateFormData({ order: "sideways" }, SCHEMA).errors.length).toBeGreaterThan(0);
  });

  it("knows every number format the engine names", () => {
    for (const format of NUMBER_FORMATS) {
      const schema: RJSFSchema = { type: "object", properties: { n: { type: "integer", format } } };
      expect(configValidator.validateFormData({ n: 1 }, schema).errors).toEqual([]);
    }
  });
});

describe("contextOf", () => {
  it("fills what the form context leaves out", () => {
    expect(contextOf(undefined)).toEqual(EMPTY_CONTEXT);
    expect(contextOf({ fields: ["a"] })).toEqual({ ...EMPTY_CONTEXT, fields: ["a"] });
    const full = { fields: ["a"], connections: ["pg"], storages: ["lake"], tables: { t: ["c"] } };
    expect(contextOf(full)).toEqual(full);
  });
});
