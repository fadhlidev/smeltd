import { describe, expect, it } from "vitest";

import { startMswServer } from "@/test/msw";
import { testClient } from "@/test/query";

import { catalogQuery, groupCatalog } from "./catalog";
import { connectionToLink, toEdges, toNodes, type View } from "./flow";
import type { Graph } from "./graph";
import { ERROR_HANDLE } from "./link-style";
import { entry, NODES, serveCatalog } from "./test-utils";

startMswServer();

/** A pipeline gen → filter(true) → log, and filter --custom--> lookup(info). */
const GRAPH: Graph = {
  kind: "Pipeline",
  steps: [
    { id: "gen", type: "generate_rows", entry: {} },
    { id: "filter", type: "filter_rows", entry: {} },
    { id: "log", type: "nope", entry: {} },
    { id: "lk", type: "stream_lookup", entry: {} },
  ],
  links: [
    { from: "gen", to: "filter", port: null, input: null, rest: {} },
    { from: "filter", to: "log", port: "true", input: null, rest: {} },
    { from: "filter", to: "lk", port: "custom", input: "side", rest: { kind: "error" } },
  ],
  layout: { gen: { x: 1, y: 2 } },
  notes: [],
};

/** No selection, drag or sizes. */
const VIEW: View = { selectedSteps: [], selectedLinks: [], selectedNotes: [], dragging: {}, measured: {} };

/** The catalog as the canvas looks it up. */
const BY_TYPE = new Map(NODES.map((e) => [e.type, e]));

describe("toNodes", () => {
  it("places, labels and gives each step its catalog entry", () => {
    const nodes = toNodes(GRAPH, VIEW, BY_TYPE);
    expect(nodes.map((n) => [n.id, n.position, n.data.info?.type ?? null, n.ariaLabel])).toEqual([
      ["gen", { x: 1, y: 2 }, "generate_rows", "gen (generate_rows)"],
      ["filter", { x: 220, y: 0 }, "filter_rows", "filter (filter_rows)"],
      ["log", { x: 440, y: 0 }, null, "log (nope)"],
      ["lk", { x: 660, y: 0 }, "stream_lookup", "lk (stream_lookup)"],
    ]);
  });

  it("adds the ports and inputs links use to the declared ones, once; error links use no port", () => {
    const [, filter, log, lk] = toNodes(GRAPH, VIEW, BY_TYPE);
    expect(filter.data.ports).toEqual(["true", "false"]);
    expect(log.data).toMatchObject({ ports: [], inputs: [] });
    expect(lk.data.inputs).toEqual(["lookup", "side"]);
    const custom = { ...GRAPH, links: [{ from: "filter", to: "log", port: "custom", input: null, rest: {} }] };
    expect(toNodes(custom, VIEW, BY_TYPE)[1].data.ports).toEqual(["true", "false", "custom"]);
    expect(toNodes(GRAPH, VIEW, BY_TYPE).every((n) => n.data.problems === null)).toBe(true);
    const problems = { errors: 1, warnings: 0, messages: ["Bad."] };
    const marked = toNodes(GRAPH, VIEW, BY_TYPE, new Map([["filter", problems]]));
    expect(marked.map((n) => n.data.problems)).toEqual([null, problems, null, null]);
    expect(marked.every((n) => n.data.metrics === null)).toBe(true);
    const ran = { status: "succeeded" as const, records_in: 1, records_out: 1, records_error: 0, records_per_sec: 1 };
    const counted = toNodes(GRAPH, VIEW, BY_TYPE, new Map(), new Map([["log", ran]]));
    expect(counted.map((n) => n.data.metrics)).toEqual([null, null, ran, null]);
    expect(counted.every((n) => n.data.breakpoint === null)).toBe(true);
    const held = toNodes(GRAPH, VIEW, BY_TYPE, new Map(), new Map(), new Map([["filter", "age > 1"]]));
    expect(held.map((n) => n.data.breakpoint)).toEqual([null, "age > 1", null, null]);
  });

  it("carries copies and names the failure output per kind", () => {
    const g: Graph = { ...GRAPH, steps: [{ id: "gen", type: "generate_rows", entry: { copies: 3 } }, GRAPH.steps[1]] };
    expect(toNodes(g, VIEW, BY_TYPE).map((n) => [n.data.copies, n.data.failure])).toEqual([[3, "error"], [1, "error"]]);
    expect(toNodes({ ...g, kind: "Workflow" }, VIEW, BY_TYPE)[0].data.failure).toBe("on failure");
  });

  it("shows drag positions, selection and measured sizes", () => {
    const view: View = { selectedSteps: ["gen"], selectedLinks: [], selectedNotes: [], dragging: { gen: { x: 9, y: 9 } }, measured: { gen: { width: 5, height: 6 } } };
    const [gen, filter] = toNodes(GRAPH, view, new Map());
    expect(gen).toMatchObject({ position: { x: 9, y: 9 }, selected: true, measured: { width: 5, height: 6 } });
    expect(filter).toMatchObject({ selected: false, measured: undefined, data: { info: null } });
  });
});

describe("toEdges and connectionToLink", () => {
  it("keys edges by link and maps ports and inputs to handles", () => {
    const edges = toEdges(GRAPH, { ...VIEW, selectedLinks: [JSON.stringify(["gen", "filter", "", "", ""])] });
    expect(edges[0]).toMatchObject({ source: "gen", target: "filter", sourceHandle: null, targetHandle: null, label: undefined, selected: true, className: "smeltd-link smeltd-link-main" });
    expect(edges[1]).toMatchObject({ sourceHandle: "true", label: "✓ true", className: "smeltd-link smeltd-link-yes" });
    expect(edges[2]).toMatchObject({ id: JSON.stringify(["filter", "lk", "custom", "side", "error"]), sourceHandle: ERROR_HANDLE, targetHandle: "side", label: "✕ error", className: "smeltd-link smeltd-link-error", selected: false });
  });

  it("marks main links sharing an output with the source's movement", () => {
    const fan: Graph = {
      kind: "Pipeline",
      steps: [{ id: "a", type: "x", entry: { movement: "distribute" } }, { id: "b", type: "x", entry: {} }, { id: "c", type: "x", entry: {} }],
      links: [
        { from: "a", to: "b", port: null, input: null, rest: {} },
        { from: "a", to: "c", port: null, input: null, rest: {} },
        { from: "b", to: "c", port: null, input: null, rest: {} },
      ],
      layout: {},
      notes: [],
    };
    const edges = toEdges(fan, VIEW);
    expect(edges.map((e) => [e.label, e.className])).toEqual([
      ["distribute", "smeltd-link smeltd-link-main smeltd-link-distribute"],
      ["distribute", "smeltd-link smeltd-link-main smeltd-link-distribute"],
      [undefined, "smeltd-link smeltd-link-main"],
    ]);
    const copied = toEdges({ ...fan, steps: fan.steps.map((s) => ({ ...s, entry: {} })) }, VIEW);
    expect(copied[0]).toMatchObject({ label: "copy", className: "smeltd-link smeltd-link-main smeltd-link-copy" });
  });

  it("styles workflow edges by when, never as shared", () => {
    const wf: Graph = {
      kind: "Workflow",
      steps: [],
      links: [
        { from: "a", to: "b", port: null, input: null, rest: { when: "on_success" } },
        { from: "a", to: "c", port: null, input: null, rest: { when: "on_failure" } },
        { from: "a", to: "d", port: null, input: null, rest: {} },
      ],
      layout: {},
      notes: [],
    };
    expect(toEdges(wf, VIEW).map((e) => [e.sourceHandle, e.label, e.className])).toEqual([
      [null, "✓ on success", "smeltd-link smeltd-link-yes"],
      [ERROR_HANDLE, "✕ on failure", "smeltd-link smeltd-link-error"],
      [null, undefined, "smeltd-link smeltd-link-main"],
    ]);
  });

  it("turns a drawn connection into a link", () => {
    expect(connectionToLink("Pipeline", { source: "a", target: "b", sourceHandle: "true", targetHandle: null })).toEqual({ from: "a", to: "b", port: "true", input: null, rest: {} });
    expect(connectionToLink("Pipeline", { id: "x", source: "a", target: "b" })).toEqual({ from: "a", to: "b", port: null, input: null, rest: {} });
  });

  it("turns a connection from the failure output into an error link", () => {
    const c = { source: "a", target: "b", sourceHandle: ERROR_HANDLE, targetHandle: "lookup" };
    expect(connectionToLink("Pipeline", c)).toEqual({ from: "a", to: "b", port: null, input: "lookup", rest: { kind: "error" } });
    expect(connectionToLink("Workflow", c)).toEqual({ from: "a", to: "b", port: null, input: "lookup", rest: { when: "on_failure" } });
  });
});

describe("groupCatalog", () => {
  it("groups by category in catalog order", () => {
    expect(groupCatalog(NODES, "").map((g) => [g.label, g.entries.map((e) => e.type)])).toEqual([
      ["Input", ["generate_rows"]],
      ["Flow", ["filter_rows"]],
      ["Lookup", ["stream_lookup"]],
      ["Output", ["log_rows"]],
    ]);
  });

  it("searches type, category and summary, ignoring case and blanks", () => {
    const list = [entry("a", "X"), entry("b", "X", { summary: "Writes rows." }), entry("c", "Output")];
    expect(groupCatalog(list, "  WRITES ")).toEqual([{ label: "X", entries: [list[1]] }]);
    expect(groupCatalog(list, "output")).toEqual([{ label: "Output", entries: [list[2]] }]);
    expect(groupCatalog(list, "zzz")).toEqual([]);
  });
});

describe("catalogQuery", () => {
  it("reads nodes for pipelines and tasks for workflows", async () => {
    serveCatalog();
    const client = testClient();
    await expect(client.fetchQuery(catalogQuery("Pipeline"))).resolves.toEqual(NODES);
    const tasks = await client.fetchQuery(catalogQuery("Workflow"));
    expect(tasks.map((t) => t.type)).toEqual(["run_pipeline"]);
  });
});
