import fc from "fast-check";
import { describe, expect, it } from "vitest";

import {
  addStep,
  connect,
  type Graph,
  type GraphLink,
  linkKey,
  move,
  remove,
} from "./graph";
import { parseGraph, writeGraph } from "./yaml-model";

/** The pipeline `smeltd init` writes, with a comment to keep. */
const HELLO = `apiVersion: smeltd/v1
kind: Pipeline
name: hello
# the greeting
params:
  GREETING: { type: string, default: hello }
nodes:
  - id: gen # makes records
    type: generate_records
    limit: 3
  - id: log
    type: write_to_log
links:
  - { from: gen, to: log }
`;

/** Parses `source`, failing the test when it can't. */
function graphOf(source: string): Graph {
  const r = parseGraph(source);
  if ("error" in r) throw new Error(r.error);
  return r.graph;
}

describe("parseGraph", () => {
  it("reads steps, links and layout of a pipeline", () => {
    const g = graphOf(
      `${HELLO}layout:\n  gen: [10, 20]\n  bad: [1]\n  worse: 3\n`,
    );
    expect(g.kind).toBe("Pipeline");
    expect(g.steps.map((s) => [s.id, s.type])).toEqual([
      ["gen", "generate_records"],
      ["log", "write_to_log"],
    ]);
    expect(g.steps[0].entry).toEqual({
      id: "gen",
      type: "generate_records",
      limit: 3,
    });
    expect(g.links).toEqual([
      { from: "gen", to: "log", port: null, input: null, rest: {} },
    ]);
    expect(g.layout).toEqual({ gen: { x: 10, y: 20 } });
  });

  it("reads a workflow's tasks and edges, keeping `when`", () => {
    const g = graphOf(
      "kind: Workflow\ntasks:\n  - { id: s, type: start }\n  - { id: d, type: success }\nedges:\n  - { from: s, to: d, when: on_success }\n",
    );
    expect(g.kind).toBe("Workflow");
    expect(g.links[0]).toEqual({
      from: "s",
      to: "d",
      port: null,
      input: null,
      rest: { when: "on_success" },
    });
  });

  it("reads ports, inputs and link kinds", () => {
    const g = graphOf(
      "kind: Pipeline\nnodes: []\nlinks:\n  - { from: a, to: b, port: 'true', input: lookup, kind: error }\n",
    );
    expect(g.links[0]).toEqual({
      from: "a",
      to: "b",
      port: "true",
      input: "lookup",
      rest: { kind: "error" },
    });
  });

  it("skips entries it can't draw and missing lists", () => {
    const g = graphOf(
      "kind: Pipeline\nnodes:\n  - { id: a }\n  - 3\n  - { id: b, type: t }\nlinks:\n  - { from: a }\n  - x\n",
    );
    expect(g.steps.map((s) => s.id)).toEqual(["b"]);
    expect(g.links).toEqual([]);
    expect(graphOf("kind: Workflow\n")).toEqual({
      kind: "Workflow",
      steps: [],
      links: [],
      layout: {},
      notes: [],
    });
  });

  it("explains broken YAML and files of another kind", () => {
    expect(parseGraph("a: [")).toEqual({
      error: expect.stringMatching(/^The YAML can't be read/),
    });
    expect(parseGraph("kind: Connection\n")).toEqual({
      error: expect.stringMatching(/isn't a Pipeline or Workflow/),
    });
    expect(parseGraph("- 1\n")).toHaveProperty("error");
    expect(parseGraph("")).toHaveProperty("error");
  });
});

describe("writeGraph", () => {
  it("writes the same graph back byte for byte", () => {
    expect(writeGraph(HELLO, graphOf(HELLO))).toBe(HELLO);
  });

  it("keeps the comment of a position that didn't move", () => {
    const src = "apiVersion: smeltd/v1\nkind: Pipeline\nname: x\nnodes:\n  - id: a\n    type: generate_rows\nlinks: []\nlayout:\n  a: [0, 0] # start\n";
    const out = writeGraph(src, addStep(graphOf(src), "filter_records", { x: 10, y: 20 }).graph);
    expect(out).toMatch(/ {2}a: \[ ?0, 0 ?\] # start\n/);
    expect(out).toMatch(/filter_records: \[ ?10, 20 ?\]/);
  });

  it("appends new steps and links, keeps comments, and writes layout", () => {
    let g = graphOf(HELLO);
    g = addStep(g, "filter_records", { x: 100.4, y: 50 }).graph;
    g = connect(g, {
      from: "gen",
      to: "filter_records",
      port: null,
      input: null,
      rest: {},
    });
    const out = writeGraph(HELLO, g);
    expect(out).toContain("# the greeting");
    expect(out).toContain("- id: gen # makes records");
    expect(out).toContain("  - id: filter_records\n    type: filter_records\n");
    expect(out).toContain("  - { from: gen, to: filter_records }\n");
    expect(out).toContain("layout:\n  filter_records: [ 100, 50 ]\n");
    expect(graphOf(out).steps.map((s) => s.id)).toEqual([
      "gen",
      "log",
      "filter_records",
    ]);
  });

  it("drops removed steps and their links, and an emptied layout", () => {
    const src = `${HELLO}layout:\n  gen: [1, 2]\n`;
    const out = writeGraph(src, remove(graphOf(src), new Set(["gen"])));
    expect(out).not.toContain("gen");
    expect(out).not.toContain("layout");
    expect(out).toContain("links: []");
  });

  it("creates missing lists and keeps entries it can't read", () => {
    const src = "kind: Pipeline\nnodes:\n  - { id: half }\n";
    const out = writeGraph(
      src,
      addStep(graphOf(src), "t", { x: 0, y: 0 }).graph,
    );
    expect(out).toContain("{ id: half }");
    const back = graphOf(out);
    expect(back.steps.map((s) => s.id)).toEqual(["t"]);
    expect(out).toMatch(/^links: \[\]$/m);
  });

  it("drops duplicate entries, keeping the first", () => {
    const src =
      "kind: Pipeline\nnodes:\n  - { id: a, type: x }\n  - { id: a, type: y }\nlinks:\n  - { from: a, to: a }\n  - { from: a, to: a }\n";
    const g = graphOf(src);
    const out = writeGraph(src, {
      ...g,
      steps: [g.steps[0]],
      links: [g.links[0]],
    });
    expect(out).toBe(
      "kind: Pipeline\nnodes:\n  - { id: a, type: x }\nlinks:\n  - { from: a, to: a }\n",
    );
  });

  it("writes workflows under tasks and edges with their extra keys", () => {
    const src = "kind: Workflow\ntasks: []\n";
    let g = addStep(graphOf(src), "start", { x: 0, y: 0 }).graph;
    g = addStep(g, "success", { x: 0, y: 0 }).graph;
    g = connect(g, {
      from: "start",
      to: "success",
      port: "p",
      input: "i",
      rest: { when: "on_failure" },
    });
    const out = writeGraph(src, g);
    expect(out).toContain(
      "edges:\n  - { from: start, to: success, port: p, input: i, when: on_failure }\n",
    );
    expect(out).toContain("tasks:\n  - id: start\n");
  });
});

/** Arbitrary graph of one kind: unique step ids, links only between them. */
const arbGraph = fc
  .record({
    kind: fc.constantFrom<Graph["kind"]>("Pipeline", "Workflow"),
    ids: fc.uniqueArray(fc.stringMatching(/^[a-z][a-z0-9_]{0,7}$/), {
      minLength: 0,
      maxLength: 8,
    }),
    seeds: fc.array(
      fc.tuple(
        fc.nat(),
        fc.nat(),
        fc.option(fc.constantFrom("true", "false")),
        fc.boolean(),
      ),
      {
        maxLength: 12,
      },
    ),
    places: fc.array(
      fc.tuple(
        fc.nat(),
        fc.integer({ min: -2000, max: 2000 }),
        fc.integer({ min: -2000, max: 2000 }),
      ),
    ),
    notes: fc.array(
      fc.record({
        text: fc.string({ maxLength: 20 }),
        at: fc.record({ x: fc.integer({ min: -2000, max: 2000 }), y: fc.integer({ min: -2000, max: 2000 }) }),
      }),
      { maxLength: 3 },
    ),
  })
  .map(({ kind, ids, seeds, places, notes }): Graph => {
    const steps = ids.map((id) => ({
      id,
      type: "t",
      entry: { id, type: "t" },
    }));
    const links: GraphLink[] = [];
    if (ids.length > 0) {
      for (const [a, b, port, error] of seeds) {
        links.push({
          from: ids[a % ids.length],
          to: ids[b % ids.length],
          port,
          input: null,
          rest: error ? { kind: "error" } : {},
        });
      }
    }
    const layout = Object.fromEntries(
      ids.length > 0
        ? places.map(([i, x, y]) => [ids[i % ids.length], { x, y }])
        : [],
    );
    const unique = [...new Map(links.map((l) => [linkKey(l), l])).values()];
    return { kind, steps, links: unique, layout, notes };
  });

describe("canvas ⇄ YAML round trip", () => {
  it("reads back exactly the graph it wrote, from an empty or a written file", () => {
    fc.assert(
      fc.property(arbGraph, arbGraph, (first, second) => {
        const empty = `apiVersion: smeltd/v1\nkind: ${first.kind}\nname: x\n`;
        const once = writeGraph(empty, first);
        expect(graphOf(once)).toEqual(first);
        const next = { ...second, kind: first.kind };
        const twice = writeGraph(once, next);
        expect(graphOf(twice)).toEqual(next);
        expect(writeGraph(twice, graphOf(twice))).toBe(twice);
      }),
    );
    // A hundred YAML round trips: about a second alone, several on a loaded machine.
  }, 20_000);

  it("keeps step config through moves", () => {
    fc.assert(
      fc.property(arbGraph, fc.integer(), fc.integer(), (g, x, y) => {
        const src = writeGraph(`kind: ${g.kind}\n`, g);
        const ids = g.steps.map((s) => s.id);
        const moved = move(
          graphOf(src),
          Object.fromEntries(ids.map((id) => [id, { x, y }])),
        );
        const back = graphOf(writeGraph(src, moved));
        expect(back.steps).toEqual(g.steps);
        for (const id of ids) expect(back.layout[id]).toEqual({ x, y });
      }),
    );
  });
});
