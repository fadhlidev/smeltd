import fc from "fast-check";
import { describe, expect, it } from "vitest";

import type { RJSFSchema } from "@rjsf/utils";

import { hintOf, uiSchemaFor, WIDGET_HINTS } from "./schema-ui";

/** A config schema shaped like the engine's `sort`: a list of `$defs` items with a hinted key. */
const SORT = {
  type: "object",
  $defs: {
    SortKey: {
      type: "object",
      properties: { name: { type: "string", "x-smeltd-widget": "field" }, order: { type: "string" } },
    },
  },
  properties: { fields: { type: "array", items: { $ref: "#/$defs/SortKey" } }, memory_mb: { type: "integer" } },
} as unknown as RJSFSchema;

/** Shaped like `table_input`: an optional connection (`anyOf` ref or null) and a query. */
const TABLE_INPUT = {
  type: "object",
  $defs: {
    ConnectionRef: {
      anyOf: [{ type: "string" }, { $ref: "#/$defs/Connection" }],
      "x-smeltd-widget": "connection",
    },
    Connection: { type: "object", properties: { host: { type: ["string", "null"] } } },
  },
  properties: {
    connection: { anyOf: [{ $ref: "#/$defs/ConnectionRef" }, { type: "null" }] },
    sql: { type: "string", "x-smeltd-widget": "sql" },
    host: { type: ["string", "null"] },
  },
} as unknown as RJSFSchema;

describe("hintOf", () => {
  it("reads the hint on the key, through a reference, and through an optional choice", () => {
    expect(hintOf({ type: "string", "x-smeltd-widget": "sql" }, {})).toBe("sql");
    expect(hintOf({ $ref: "#/$defs/ConnectionRef" }, TABLE_INPUT)).toBe("connection");
    expect(hintOf((TABLE_INPUT.properties as Record<string, RJSFSchema>).connection, TABLE_INPUT)).toBe("connection");
  });

  it("ignores unknown hints, missing references and real choices", () => {
    expect(hintOf({ type: "string", "x-smeltd-widget": "colour" }, {})).toBeUndefined();
    expect(hintOf({ $ref: "#/$defs/Missing" }, TABLE_INPUT)).toBeUndefined();
    expect(hintOf({ $ref: "https://elsewhere/x" }, TABLE_INPUT)).toBeUndefined();
    expect(hintOf({ anyOf: [{ type: "string", "x-smeltd-widget": "field" }, { type: "integer" }] } as RJSFSchema, {})).toBeUndefined();
    expect(hintOf({ type: "string" }, {})).toBeUndefined();
  });
});

describe("uiSchemaFor", () => {
  it("gives no UI schema to a schema without hints", () => {
    expect(uiSchemaFor({ type: "object", properties: { rows: { type: "integer" } } })).toEqual({});
    expect(uiSchemaFor({})).toEqual({});
  });

  it("maps a hinted key to its widget, and a connection to the field that replaces its choice", () => {
    expect(uiSchemaFor(TABLE_INPUT)).toEqual({
      connection: { "ui:field": "connection", "ui:fieldReplacesAnyOrOneOf": true },
      sql: { "ui:widget": "sql" },
      "ui:definitions": { "#/$defs/ConnectionRef": { "ui:field": "connection", "ui:fieldReplacesAnyOrOneOf": true } },
    });
  });

  it("maps a storage to the field that replaces its choice", () => {
    const schema = {
      $defs: { StorageRef: { anyOf: [{ type: "string" }, { type: "object" }], "x-smeltd-widget": "storage" } },
      properties: { storage: { anyOf: [{ $ref: "#/$defs/StorageRef" }, { type: "null" }] } },
    } as unknown as RJSFSchema;
    const field = { "ui:field": "storage", "ui:fieldReplacesAnyOrOneOf": true };
    expect(uiSchemaFor(schema)).toEqual({ storage: field, "ui:definitions": { "#/$defs/StorageRef": field } });
  });

  it("gives each hinted definition its own entry, used wherever it is referenced", () => {
    expect(uiSchemaFor(SORT)).toEqual({ "ui:definitions": { "#/$defs/SortKey": { name: { "ui:widget": "field" } } } });
  });

  it("walks inline objects and list items", () => {
    const schema = {
      properties: {
        list: { type: "array", items: { type: "string", "x-smeltd-widget": "field" } },
        rows: { type: "array", items: { type: "object", properties: { a: { type: "string", "x-smeltd-widget": "expression" } } } },
        nested: { type: "object", properties: { plain: { type: "string" } } },
      },
    } as unknown as RJSFSchema;
    expect(uiSchemaFor(schema)).toEqual({
      list: { items: { "ui:widget": "field" } },
      rows: { items: { a: { "ui:widget": "expression" } } },
    });
  });

  it("puts every hinted key of a generated schema under its own name", () => {
    const key = fc.stringMatching(/^[a-z][a-z_]{0,8}$/);
    fc.assert(
      fc.property(fc.dictionary(key, fc.constantFrom(...WIDGET_HINTS, undefined)), (hints) => {
        const properties = Object.fromEntries(
          Object.entries(hints).map(([k, h]) => [k, h ? { type: "string", "x-smeltd-widget": h } : { type: "string" }]),
        );
        const ui = uiSchemaFor({ type: "object", properties } as unknown as RJSFSchema);
        for (const [k, h] of Object.entries(hints)) {
          if (!h) expect(ui[k]).toBeUndefined();
          else if (h === "connection" || h === "storage") expect(ui[k]["ui:field"]).toBe(h);
          else expect(ui[k]).toEqual({ "ui:widget": h });
        }
      }),
    );
  });
});
