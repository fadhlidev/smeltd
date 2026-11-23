import { describe, expect, it } from "vitest";

import { startMswServer } from "@/test/msw";
import { testClient } from "@/test/query";

import { catalogQuery, groupCatalog } from "./catalog";
import { connectionToLink, toEdges, toNodes, type View } from "./flow";
import type { Graph } from "./graph";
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
};

/** No selection, drag or sizes. */
const VIEW: View = { selectedSteps: [], selectedLinks: [], dragging: {}, measured: {} };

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

  it("adds the ports and inputs links use to the declared ones, once", () => {
    const [, filter, log, lk] = toNodes(GRAPH, VIEW, BY_TYPE);
    expect(filter.data.ports).toEqual(["true", "false", "custom"]);
    expect(log.data).toMatchObject({ ports: [], inputs: [] });
    expect(lk.data.inputs).toEqual(["lookup", "side"]);
  });

  it("shows drag positions, selection and measured sizes", () => {
    const view: View = { selectedSteps: ["gen"], selectedLinks: [], dragging: { gen: { x: 9, y: 9 } }, measured: { gen: { width: 5, height: 6 } } };
    const [gen, filter] = toNodes(GRAPH, view, new Map());
    expect(gen).toMatchObject({ position: { x: 9, y: 9 }, selected: true, measured: { width: 5, height: 6 } });
    expect(filter).toMatchObject({ selected: false, measured: undefined, data: { info: null } });
  });
});

describe("toEdges and connectionToLink", () => {
  it("keys edges by link and maps ports and inputs to handles", () => {
    const edges = toEdges(GRAPH, { ...VIEW, selectedLinks: [JSON.stringify(["gen", "filter", "", "", ""])] });
    expect(edges[0]).toMatchObject({ source: "gen", target: "filter", sourceHandle: null, targetHandle: null, label: undefined, selected: true });
    expect(edges[2]).toMatchObject({ id: JSON.stringify(["filter", "lk", "custom", "side", "error"]), sourceHandle: "custom", targetHandle: "side", label: "custom", selected: false });
  });

  it("turns a drawn connection into a link", () => {
    expect(connectionToLink({ source: "a", target: "b", sourceHandle: "true", targetHandle: null })).toEqual({ from: "a", to: "b", port: "true", input: null, rest: {} });
    expect(connectionToLink({ id: "x", source: "a", target: "b" })).toEqual({ from: "a", to: "b", port: null, input: null, rest: {} });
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
