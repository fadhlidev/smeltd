import { describe, expect, it } from "vitest";

import type { Graph, GraphLink } from "./graph";
import { connectionName, fieldNames, fieldSources, tableNamespace, upstreamGraph, wantsTables } from "./step-context";

/** A link `from` → `to` with optional extras. */
function link(from: string, to: string, extra: Partial<GraphLink> = {}): GraphLink {
  return { from, to, port: null, input: null, rest: {}, ...extra };
}

/** a → c, b →(port t) c, b →(errors) c, c → d, and a loose x. */
const GRAPH: Graph = {
  kind: "Pipeline",
  steps: ["a", "b", "c", "d", "x"].map((id) => ({ id, type: "t", entry: { id, type: "t" } })),
  links: [link("a", "c"), link("b", "c", { port: "t" }), link("b", "c", { rest: { kind: "error" } }), link("a", "c"), link("c", "d")],
  layout: { a: { x: 1, y: 1 } },
  notes: [],
};

describe("fieldSources", () => {
  it("lists each distinct source feeding the step, error outputs marked", () => {
    expect(fieldSources(GRAPH, "c")).toEqual([
      { node: "a", port: null, errors: false },
      { node: "b", port: "t", errors: false },
      { node: "b", port: null, errors: true },
    ]);
    expect(fieldSources(GRAPH, "a")).toEqual([]);
  });

  it("has none in a workflow, whose tasks take no records", () => {
    expect(fieldSources({ ...GRAPH, kind: "Workflow" }, "c")).toEqual([]);
  });
});

describe("upstreamGraph", () => {
  it("keeps only the steps feeding the step, and the links among them", () => {
    const up = upstreamGraph(GRAPH, "d");
    expect(up.steps.map((s) => s.id)).toEqual(["a", "b", "c"]);
    expect(up.links).toHaveLength(4);
    expect(up.layout).toEqual({});
    expect(upstreamGraph(GRAPH, "a").steps).toEqual([]);
  });

  it("stops at a cycle through the step itself", () => {
    const loop: Graph = { ...GRAPH, links: [link("a", "b"), link("b", "a")] };
    expect(upstreamGraph(loop, "a").steps.map((s) => s.id)).toEqual(["b"]);
  });
});

describe("answer shapes", () => {
  it("merges field names once each, skipping missing samples", () => {
    const answer = (names: string[]) => ({
      node: "n",
      known: true,
      steps: [],
      fields: names.map((name) => ({ name, type: "Utf8", nullable: true })),
    });
    expect(fieldNames([answer(["a", "b"]), undefined, answer(["b", "c"])])).toEqual(["a", "b", "c"]);
    expect(fieldNames([])).toEqual([]);
  });

  it("nests tables by schema for SQL completion", () => {
    const col = (name: string) => ({ name, database_type: "text" });
    expect(
      tableNamespace({
        connection: "c",
        tables: [
          { schema: "public", table: "a", columns: [col("x"), col("y")] },
          { schema: "public", table: "b", columns: [] },
          { schema: "s", table: "c", columns: [col("z")] },
        ],
      }),
    ).toEqual({ public: { a: ["x", "y"], b: [] }, s: { c: ["z"] } });
    expect(tableNamespace(undefined)).toEqual({});
  });

  it("reads a named connection only", () => {
    expect(connectionName({ connection: "wh" })).toBe("wh");
    expect(connectionName({ connection: "" })).toBeNull();
    expect(connectionName({ connection: { host: "h" } })).toBeNull();
    expect(connectionName({})).toBeNull();
  });

  it("knows a schema with a query", () => {
    expect(wantsTables({ properties: { sql: { type: "string", "x-smeltd-widget": "sql" } } })).toBe(true);
    expect(wantsTables({ properties: { e: { "x-smeltd-widget": "expression" } } })).toBe(false);
    expect(wantsTables(undefined)).toBe(false);
  });
});
