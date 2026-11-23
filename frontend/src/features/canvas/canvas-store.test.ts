import { EdgeChangeset, NodeChangeset } from "@xyflow/react";
import { describe, expect, it } from "vitest";

import { createCanvasStore, HISTORY_LIMIT, isDirty, reloadCanvas } from "./canvas-store";
import type { Graph, GraphLink } from "./graph";

/** A link `from` → `to` on main ports. */
function link(from: string, to: string): GraphLink {
  return { from, to, port: null, input: null, rest: {} };
}

/** A pipeline a → b. */
const START: Graph = {
  kind: "Pipeline",
  steps: ["a", "b"].map((id) => ({ id, type: "t", entry: { id, type: "t" } })),
  links: [link("a", "b")],
  layout: { a: { x: 0, y: 0 } },
  notes: [],
};

/** A fresh store on {@link START} with helpers for its history. */
function setup() {
  const store = createCanvasStore(START);
  return {
    store,
    s: () => store.getState(),
    undo: () => store.temporal.getState().undo(),
    redo: () => store.temporal.getState().redo(),
    past: () => store.temporal.getState().pastStates.length,
  };
}

describe("canvas store edits", () => {
  it("adds a step, selects it alone, and undoes it", () => {
    const { s, undo, redo, past } = setup();
    s().add("filter", { x: 5, y: 6 });
    expect(s().graph.steps.map((x) => x.id)).toEqual(["a", "b", "filter"]);
    expect(s().selectedSteps).toEqual(["filter"]);
    expect(past()).toBe(1);
    undo();
    expect(s().graph).toBe(START);
    redo();
    expect(s().graph.layout.filter).toEqual({ x: 5, y: 6 });
  });

  it("links when allowed and records nothing when refused", () => {
    const { s, past } = setup();
    s().link(link("b", "a"));
    expect(past()).toBe(0);
    s().link(link("a", "a"));
    expect(past()).toBe(0);
    s().add("c", { x: 0, y: 0 });
    s().link(link("b", "c"));
    expect(s().graph.links).toHaveLength(2);
    expect(past()).toBe(2);
  });

  it("removes steps and links as one undoable edit, dropping them from the selection", () => {
    const { s, undo, past } = setup();
    s().selectAll();
    s().remove(["a"], [JSON.stringify(["a", "b", "", "", ""])]);
    expect(s().graph.steps.map((x) => x.id)).toEqual(["b"]);
    expect(s().selectedSteps).toEqual(["b"]);
    expect(s().selectedLinks).toEqual([]);
    expect(past()).toBe(1);
    undo();
    expect(s().graph).toBe(START);
    s().remove(["nope"], []);
    expect(past()).toBe(0);
  });

  it("copies the selection and pastes it with fresh ids, selected", () => {
    const { s } = setup();
    expect(s().copySelection()).toBeNull();
    s().selectAll();
    const clip = s().copySelection();
    expect(clip?.links).toEqual([link("a", "b")]);
    s().paste(clip!);
    expect(s().selectedSteps).toEqual(["a_2", "b_2"]);
    expect(s().graph.links.at(-1)).toEqual(link("a_2", "b_2"));
  });

  it("caps the history", () => {
    const { s, past } = setup();
    for (let i = 0; i <= HISTORY_LIMIT + 5; i += 1) s().add("t", { x: i, y: 0 });
    expect(past()).toBe(HISTORY_LIMIT);
  });

  it("loads another version with a fresh history and no selection", () => {
    const { store, s, past } = setup();
    s().add("x", { x: 0, y: 0 });
    expect(s().saved).toBe(START);
    s().markSaved(s().graph, "");
    expect(s().saved).toBe(s().graph);
    reloadCanvas(store, { ...START, steps: [] }, "kind: Pipeline\n");
    expect(s().graph.steps).toEqual([]);
    expect(s().saved).toBe(s().graph);
    expect(s().source).toBe("kind: Pipeline\n");
    expect(isDirty(s())).toBe(false);
    expect(s().selectedSteps).toEqual([]);
    expect(past()).toBe(0);
  });
});

describe("canvas store view changes", () => {
  it("tracks a drag without history, then records its end as one step", () => {
    const { s, undo, past } = setup();
    s().nodesChanged(new NodeChangeset([{ id: "a", type: "position", position: { x: 1, y: 1 }, dragging: true }]));
    s().nodesChanged(new NodeChangeset([{ id: "a", type: "position", position: { x: 9, y: 9 }, dragging: true }]));
    expect(s().dragging).toEqual({ a: { x: 9, y: 9 } });
    expect(past()).toBe(0);
    s().nodesChanged(new NodeChangeset([{ id: "a", type: "position", position: { x: 10.6, y: 9 }, dragging: false }]));
    expect(s().dragging).toEqual({});
    expect(s().graph.layout.a).toEqual({ x: 11, y: 9 });
    expect(past()).toBe(1);
    undo();
    expect(s().graph.layout.a).toEqual({ x: 0, y: 0 });
  });

  it("ignores position changes without a position", () => {
    const { s, past } = setup();
    const before = s().dragging;
    s().nodesChanged(new NodeChangeset([{ id: "a", type: "position" }]));
    expect(s().dragging).toBe(before);
    expect(past()).toBe(0);
  });

  it("keeps selection and sizes out of the history", () => {
    const { s, past } = setup();
    s().nodesChanged(
      new NodeChangeset([
        { id: "a", type: "select", selected: true },
        { id: "a", type: "dimensions", dimensions: { width: 10, height: 20 } },
        { id: "b", type: "dimensions" },
      ]),
    );
    expect(s().selectedSteps).toEqual(["a"]);
    expect(s().measured).toEqual({ a: { width: 10, height: 20 } });
    const measured = s().measured;
    s().nodesChanged(new NodeChangeset([{ id: "a", type: "dimensions", dimensions: { width: 10, height: 20 } }]));
    expect(s().measured).toBe(measured);
    s().nodesChanged(new NodeChangeset([{ id: "a", type: "select", selected: false }]));
    expect(s().selectedSteps).toEqual([]);
    expect(past()).toBe(0);
  });

  it("selects links by key", () => {
    const { s } = setup();
    const selected = s().selectedLinks;
    s().linksChanged(new EdgeChangeset([{ id: "k", type: "remove" }]));
    expect(s().selectedLinks).toBe(selected);
    s().linksChanged(new EdgeChangeset([{ id: "k", type: "select", selected: true }]));
    expect(s().selectedLinks).toEqual(["k"]);
  });
});

describe("text edits", () => {
  it("takes typed text and its graph as one undoable edit, dropping a gone selection", () => {
    const { s, undo, past } = setup();
    s().selectAll();
    const next = { ...START, steps: START.steps.slice(0, 1), links: [] };
    s().setText("text", next);
    expect(s()).toMatchObject({ source: "text", graph: next, selectedSteps: ["a"], selectedLinks: [] });
    expect(isDirty(s())).toBe(true);
    s().setText("text", START);
    expect(past()).toBe(1);
    undo();
    expect(s()).toMatchObject({ source: "", graph: START });
    expect(isDirty(s())).toBe(false);
  });

  it("is dirty while the text alone differs, until saved", () => {
    const { s } = setup();
    s().setText("t", START);
    expect(isDirty(s())).toBe(true);
    s().markSaved(START, "t");
    expect(isDirty(s())).toBe(false);
  });

  it("records the editor's read error outside the history", () => {
    const { s, past } = setup();
    s().setDraftError("bad");
    const before = s();
    s().setDraftError("bad");
    expect(s()).toBe(before);
    expect(s().draftError).toBe("bad");
    s().setDraftError(null);
    expect(s().draftError).toBeNull();
    expect(past()).toBe(0);
  });
});
