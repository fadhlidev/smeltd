import { describe, expect, it } from "vitest";

import {
  addStep,
  type Graph,
  type GraphLink,
  connect,
  copy,
  freeId,
  linkKey,
  linkProblem,
  move,
  paste,
  positionOf,
  remove,
} from "./graph";

/** A link `from` → `to` on main ports. */
function link(
  from: string,
  to: string,
  extra: Partial<GraphLink> = {},
): GraphLink {
  return { from, to, port: null, input: null, rest: {}, ...extra };
}

/** A pipeline a → b → c with `a` placed and the others not. */
function sample(kind: Graph["kind"] = "Pipeline"): Graph {
  return {
    kind,
    steps: ["a", "b", "c"].map((id) => ({
      id,
      type: "t",
      entry: { id, type: "t", k: id },
    })),
    links: [link("a", "b"), link("b", "c")],
    layout: { a: { x: 5, y: 6 } },
    notes: [],
  };
}

describe("linkKey", () => {
  it("tells links apart by port, input and kind, not by other keys", () => {
    const base = linkKey(link("a", "b"));
    expect(linkKey(link("a", "b", { port: "true" }))).not.toBe(base);
    expect(linkKey(link("a", "b", { input: "lookup" }))).not.toBe(base);
    expect(linkKey(link("a", "b", { rest: { kind: "error" } }))).not.toBe(base);
    expect(linkKey(link("a", "b", { rest: { when: "on_success" } }))).toBe(
      base,
    );
  });
});

describe("positionOf", () => {
  it("uses the layout entry when there is one", () => {
    expect(positionOf(sample(), "a")).toEqual({ x: 5, y: 6 });
  });

  it("places unplaced steps on a grid by file order, four per row", () => {
    const g = sample();
    expect(positionOf(g, "b")).toEqual({ x: 220, y: 0 });
    const wide = {
      ...g,
      steps: [
        ...g.steps,
        ...["d", "e"].map((id) => ({ id, type: "t", entry: {} })),
      ],
    };
    expect(positionOf(wide, "e")).toEqual({ x: 0, y: 120 });
  });

  it("puts an unknown id at the origin", () => {
    expect(positionOf(sample(), "zz")).toEqual({ x: 0, y: 0 });
  });
});

describe("freeId", () => {
  it("keeps a free name and numbers a taken one", () => {
    expect(freeId("x", new Set())).toBe("x");
    expect(freeId("x", new Set(["x", "x_2"]))).toBe("x_3");
  });
});

describe("addStep", () => {
  it("names the step after its type, unique, and places it", () => {
    const { graph, id } = addStep(
      addStep(sample(), "filter", { x: 1, y: 2 }).graph,
      "filter",
      { x: 3, y: 4 },
    );
    expect(id).toBe("filter_2");
    expect(graph.steps.at(-1)).toEqual({
      id: "filter_2",
      type: "filter",
      entry: { id: "filter_2", type: "filter" },
    });
    expect(graph.layout.filter_2).toEqual({ x: 3, y: 4 });
  });
});

describe("linkProblem / connect", () => {
  it("refuses self links, duplicates and pipeline circles", () => {
    const g = sample();
    expect(linkProblem(g, link("a", "a"))).toMatch(/itself/);
    expect(linkProblem(g, link("a", "b"))).toMatch(/already/);
    expect(linkProblem(g, link("c", "a"))).toMatch(/circle/);
    expect(connect(g, link("c", "a"))).toBe(g);
  });

  it("lets a workflow loop back", () => {
    const g = connect(sample("Workflow"), link("c", "a"));
    expect(g.links).toHaveLength(3);
  });

  it("adds a valid link at the end, and a second port between the same steps", () => {
    const g = connect(
      connect(sample(), link("a", "c")),
      link("a", "b", { port: "false" }),
    );
    expect(g.links.map(linkKey)).toContain(
      linkKey(link("a", "b", { port: "false" })),
    );
    expect(g.links).toHaveLength(4);
  });

  it("follows branches when looking for a circle", () => {
    const g = connect(sample(), link("a", "c"));
    expect(linkProblem(g, link("c", "b"))).toMatch(/circle/);
  });
});

describe("remove", () => {
  it("drops steps with their links and positions", () => {
    const g = remove(sample(), new Set(["a"]));
    expect(g.steps.map((s) => s.id)).toEqual(["b", "c"]);
    expect(g.links).toEqual([link("b", "c")]);
    expect(g.layout).toEqual({});
  });

  it("drops single links by key", () => {
    const g = remove(sample(), new Set(), new Set([linkKey(link("b", "c"))]));
    expect(g.links).toEqual([link("a", "b")]);
    expect(g.steps).toHaveLength(3);
  });

  it("returns the same graph when nothing matches", () => {
    const g = sample();
    expect(remove(g, new Set(["zz"]))).toBe(g);
  });
});

describe("move", () => {
  it("rounds positions to whole pixels", () => {
    expect(move(sample(), { b: { x: 1.4, y: 2.6 } }).layout.b).toEqual({
      x: 1,
      y: 3,
    });
  });
});

describe("copy / paste", () => {
  it("copies inner links only and pastes with fresh ids, offset", () => {
    const g = sample();
    const clip = copy(g, new Set(["a", "b"]));
    expect(clip.links).toEqual([link("a", "b")]);
    const { graph, ids } = paste(g, clip);
    expect(ids).toEqual(["a_2", "b_2"]);
    expect(graph.steps.at(-1)?.entry).toEqual({ id: "b_2", type: "t", k: "b" });
    expect(graph.links.at(-1)).toEqual(link("a_2", "b_2"));
    expect(graph.layout.a_2).toEqual({ x: 45, y: 46 });
    expect(graph.layout.b_2).toEqual({ x: 260, y: 40 });
  });

  it("keeps ids that are free and pastes twice without clashes", () => {
    const g = sample();
    const clip = copy(g, new Set(["c"]));
    const once = paste(remove(g, new Set(["c"])), clip);
    expect(once.ids).toEqual(["c"]);
    expect(paste(once.graph, clip).ids).toEqual(["c_2"]);
  });

  it("places a step with no saved position at the origin plus the offset", () => {
    const { graph } = paste(sample(), {
      steps: [{ id: "n", type: "t", entry: {} }],
      links: [],
      layout: {},
    });
    expect(graph.layout.n).toEqual({ x: 40, y: 40 });
  });
});
