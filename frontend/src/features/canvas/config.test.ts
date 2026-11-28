import fc from "fast-check";
import { describe, expect, it } from "vitest";

import { createCanvasStore } from "./canvas-store";
import { configOf, type Graph, setConfig, type Step } from "./graph";
import { parseGraph, writeGraph } from "./yaml-model";

/** A step whose entry is its id, type and `config`, in that order. */
function step(id: string, config: Record<string, unknown> = {}, own: Record<string, unknown> = {}): Step {
  return { id, type: "t", entry: { id, type: "t", ...own, ...config } };
}

/** A pipeline of one configured step `a` and a bare step `b`. */
const START: Graph = {
  kind: "Pipeline",
  steps: [step("a", { limit: 3, fields: ["x"] }, { copies: 2 }), step("b")],
  links: [],
  layout: {},
  notes: [],
};

/** The graph a source holds; fails the test when it doesn't parse. */
function graphOf(source: string): Graph {
  const parsed = parseGraph(source);
  if ("error" in parsed) throw new Error(parsed.error);
  return parsed.graph;
}

describe("configOf", () => {
  it("is the entry without the step keys of the kind", () => {
    expect(configOf("Pipeline", START.steps[0])).toEqual({ limit: 3, fields: ["x"] });
    const task = step("t", { url: "u" }, { for_each_record: true, timeout: "1m", retry: { attempts: 2 }, copies: 1 });
    expect(configOf("Workflow", task)).toEqual({ url: "u", copies: 1 });
    expect(configOf("Pipeline", step("b"))).toEqual({});
  });
});

describe("setConfig", () => {
  it("keeps step keys and key order, drops cleared keys, adds new ones last", () => {
    const next = setConfig(START, "a", { fields: ["y"], gone: undefined, limit: 3, extra: true });
    expect(Object.entries(next.steps[0].entry)).toEqual([
      ["id", "a"],
      ["type", "t"],
      ["copies", 2],
      ["limit", 3],
      ["fields", ["y"]],
      ["extra", true],
    ]);
    expect(next.steps[1]).toBe(START.steps[1]);
    expect(setConfig(START, "a", {}).steps[0].entry).toEqual({ id: "a", type: "t", copies: 2 });
  });

  it("never lets config overwrite a step key", () => {
    const next = setConfig(START, "a", { id: "z", type: "other", copies: 9, movement: "copy", partition_by: ["k"], limit: 3, fields: ["x"] });
    expect(next).toBe(START);
  });

  it("returns the same graph for a missing step or an edit that changes nothing", () => {
    expect(setConfig(START, "nope", { limit: 1 })).toBe(START);
    expect(setConfig(START, "a", { fields: ["x"], limit: 3 })).toBe(START);
  });

  it("round-trips any config: what is set is what configOf reads back", () => {
    const value = fc.oneof(fc.string(), fc.integer(), fc.boolean(), fc.array(fc.string(), { maxLength: 3 }));
    const key = fc.stringMatching(/^[a-z_]{1,8}$/).filter((k) => !["id", "type", "copies", "movement", "partition_by"].includes(k));
    fc.assert(
      fc.property(fc.dictionary(key, value), (config) => {
        const next = setConfig(START, "b", config);
        expect(configOf("Pipeline", next.steps[1])).toEqual(config);
        expect(next.steps[1].entry.id).toBe("b");
        expect(setConfig(next, "b", config)).toBe(next);
      }),
    );
  });
});

describe("writing a config edit back to the file", () => {
  const SOURCE = `apiVersion: smeltd/v1
kind: Pipeline
name: demo
nodes:
  - id: gen # makes records
    type: generate_records
    # how many
    limit: 3
    seed: 1
  - { id: log, type: write_to_log }
links:
  - { from: gen, to: log }
`;

  it("changes only the edited key and keeps every comment", () => {
    const graph = graphOf(SOURCE);
    const out = writeGraph(SOURCE, setConfig(graph, "gen", { limit: 10, seed: 1 }));
    expect(out).toBe(SOURCE.replace("limit: 3", "limit: 10"));
  });

  it("keeps the comment after a changed value", () => {
    const source = SOURCE.replace("seed: 1", "seed: 1 # fixed");
    const out = writeGraph(source, setConfig(graphOf(source), "gen", { limit: 3, seed: 2 }));
    expect(out).toBe(source.replace("seed: 1", "seed: 2"));
  });

  it("removes cleared keys and adds new ones last", () => {
    const graph = graphOf(SOURCE);
    const out = writeGraph(SOURCE, setConfig(graph, "gen", { limit: 3, schema: "s" }));
    expect(out).toContain("    limit: 3\n    schema: s\n");
    expect(out).not.toContain("seed");
    expect(out).toContain("# makes records");
  });

  it("turns a flow entry that gains a nested value into block style", () => {
    const graph = graphOf(SOURCE);
    const out = writeGraph(SOURCE, setConfig(graph, "log", { fields: ["a", "b"] }));
    expect(out).toContain("  - id: log\n    type: write_to_log\n    fields:\n");
    expect(graphOf(out).steps[1].entry).toEqual({ id: "log", type: "write_to_log", fields: ["a", "b"] });
  });

  it("keeps a flow entry flow when the new value is flat", () => {
    const out = writeGraph(SOURCE, setConfig(graphOf(SOURCE), "log", { level: "info" }));
    expect(out).toContain("{ id: log, type: write_to_log, level: info }");
  });

  it("writes an unchanged graph back as the same text", () => {
    expect(writeGraph(SOURCE, graphOf(SOURCE))).toBe(SOURCE);
  });
});

describe("canvas store configure", () => {
  it("records a config edit as one undo step, and a no-op as none", () => {
    const store = createCanvasStore(START);
    const past = () => store.temporal.getState().pastStates.length;
    store.getState().configure("a", { limit: 3, fields: ["x"] });
    expect(past()).toBe(0);
    expect(store.getState().graph).toBe(START);
    store.getState().configure("a", { limit: 4 });
    expect(past()).toBe(1);
    expect(configOf("Pipeline", store.getState().graph.steps[0])).toEqual({ limit: 4 });
    store.temporal.getState().undo();
    expect(store.getState().graph).toBe(START);
  });
});
