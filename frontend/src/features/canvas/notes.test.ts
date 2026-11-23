import { NodeChangeset } from "@xyflow/react";
import { describe, expect, it } from "vitest";

import { freeSpot } from "./canvas-editor";
import { createCanvasStore, noteId, noteIndex } from "./canvas-store";
import { toNoteNodes } from "./flow";
import { addNote, editNote, type Graph, type GraphLink, removeNotes } from "./graph";
import { parseGraph, writeGraph } from "./yaml-model";

/** The graph `source` parses to (the test fails when it can't). */
function graphOf(source: string): { graph: Graph } {
  const parsed = parseGraph(source);
  if ("error" in parsed) throw new Error(parsed.error);
  return parsed;
}

/** A link `from` → `to` on main ports. */
const link = (from: string, to: string): GraphLink => ({ from, to, port: null, input: null, rest: {} });

/** A pipeline a → b, both stacked at the origin, with one note. */
const START: Graph = {
  kind: "Pipeline",
  steps: ["a", "b"].map((id) => ({ id, type: "t", entry: { id, type: "t" } })),
  links: [link("a", "b")],
  layout: { a: { x: 0, y: 0 }, b: { x: 0, y: 0 } },
  notes: [{ text: "hello", at: { x: 10, y: 200 } }],
};

/** A fresh store on {@link START} with helpers for its history. */
function setup() {
  const store = createCanvasStore(START);
  return { s: () => store.getState(), undo: () => store.temporal.getState().undo(), past: () => store.temporal.getState().pastStates.length };
}

describe("note ids", () => {
  it("round-trips an index and tells steps apart", () => {
    expect(noteIndex(noteId(3))).toBe(3);
    expect(noteIndex("a")).toBeNull();
    expect(noteIndex(`${noteId(0)}x`)).toBeNull();
    expect(noteIndex("smeltd:note:-1")).toBeNull();
  });
});

describe("note graph edits", () => {
  it("adds, edits, moves and removes notes, rounding places", () => {
    const { graph, index } = addNote(START, "x", { x: 1.4, y: 2.6 });
    expect(index).toBe(1);
    expect(graph.notes[1]).toEqual({ text: "x", at: { x: 1, y: 3 } });
    expect(editNote(graph, 1, { text: "y" }).notes[1].text).toBe("y");
    expect(editNote(graph, 1, { at: { x: 5.5, y: 0 } }).notes[1].at).toEqual({ x: 6, y: 0 });
    expect(removeNotes(graph, new Set([0])).notes).toEqual([{ text: "x", at: { x: 1, y: 3 } }]);
  });

  it("returns the same graph for no-op edits", () => {
    expect(editNote(START, 0, { text: "hello" })).toBe(START);
    expect(editNote(START, 7, { text: "z" })).toBe(START);
    expect(removeNotes(START, new Set([9]))).toBe(START);
  });
});

describe("canvas store notes and arrange", () => {
  it("adds a note selected alone, edits its text, and undoes each as one step", () => {
    const { s, undo, past } = setup();
    s().note({ x: 0, y: 400 });
    expect(s().selectedNotes).toEqual([1]);
    expect(s().selectedSteps).toEqual([]);
    s().noteText(1, "why");
    s().noteText(1, "why");
    expect(past()).toBe(2);
    expect(s().graph.notes[1].text).toBe("why");
    undo();
    expect(s().graph.notes[1].text).toBe("");
  });

  it("selects, drags and deletes notes through canvas changes", () => {
    const { s, past } = setup();
    s().nodesChanged(new NodeChangeset([{ id: noteId(0), type: "select", selected: true }]));
    expect(s().selectedNotes).toEqual([0]);
    expect(s().selectedSteps).toEqual([]);
    s().nodesChanged(new NodeChangeset([{ id: noteId(0), type: "position", position: { x: 50, y: 60 }, dragging: false }]));
    expect(s().graph.notes[0].at).toEqual({ x: 50, y: 60 });
    expect(s().graph.layout).toEqual(START.layout);
    s().remove([noteId(0), "b"], []);
    expect(s().graph.notes).toEqual([]);
    expect(s().graph.steps.map((x) => x.id)).toEqual(["a"]);
    expect(s().selectedNotes).toEqual([]);
    s().nodesChanged(new NodeChangeset([{ id: noteId(0), type: "select", selected: false }]));
    expect(past()).toBe(2);
  });

  it("drops notes through removeNotes, a no-op when none exists", () => {
    const { s, past } = setup();
    s().removeNotes([5]);
    expect(past()).toBe(0);
    s().removeNotes([0]);
    expect(s().graph.notes).toEqual([]);
  });

  it("arranges the steps left to right in one undoable step", () => {
    const { s, undo, past } = setup();
    s().arrange();
    expect(s().graph.layout.a.x).toBeLessThan(s().graph.layout.b.x);
    expect(s().graph.notes).toEqual(START.notes);
    expect(past()).toBe(1);
    undo();
    expect(s().graph.layout).toEqual(START.layout);
  });

  it("does nothing to arrange on an empty graph", () => {
    const store = createCanvasStore({ ...START, steps: [], links: [], layout: {} });
    store.getState().arrange();
    expect(store.temporal.getState().pastStates).toHaveLength(0);
  });
});

describe("toNoteNodes", () => {
  it("draws notes under the steps, following drags and passing text edits on", () => {
    const edits: [number, string][] = [];
    const [node] = toNoteNodes(
      START,
      { selectedSteps: [], selectedLinks: [], selectedNotes: [0], dragging: { [noteId(0)]: { x: 1, y: 2 } }, measured: {} },
      (i, t) => edits.push([i, t]),
    );
    expect(node).toMatchObject({ id: noteId(0), type: "note", position: { x: 1, y: 2 }, selected: true, zIndex: -1, data: { text: "hello" } });
    node.data.onText("bye");
    expect(edits).toEqual([[0, "bye"]]);
  });
});

describe("freeSpot", () => {
  it("is the origin on an empty canvas, else below everything", () => {
    expect(freeSpot({ ...START, steps: [], notes: [] })).toEqual({ x: 0, y: 0 });
    expect(freeSpot(START)).toEqual({ x: 0, y: 320 });
  });
});

describe("notes in YAML", () => {
  const SRC = `apiVersion: smeltd/v1
kind: Pipeline
name: x
steps: []
notes:
  # why the graph looks like this
  - text: first
    at: [1, 2] # top
  - { text: 7, at: [0] }
  - text: second
    at: [3, 4]
`;

  it("reads valid notes only, and skips a missing list", () => {
    expect(graphOf(SRC).graph.notes).toEqual([
      { text: "first", at: { x: 1, y: 2 } },
      { text: "second", at: { x: 3, y: 4 } },
    ]);
    expect(graphOf(SRC.replace(/notes:[\s\S]*/, "notes: 5\n")).graph.notes).toEqual([]);
  });

  it("edits a note in place, keeping comments, and drops the key with the last note", () => {
    const graph = graphOf(SRC).graph;
    const edited = writeGraph(SRC, { ...graph, notes: [{ ...graph.notes[0], text: "changed" }, graph.notes[1]] });
    expect(edited).toContain("# why the graph looks like this");
    expect(edited).toContain("text: changed");
    expect(edited).toMatch(/at: \[ ?1, 2 ?\] # top/);
    expect(graphOf(edited).graph.notes[1]).toEqual({ text: "second", at: { x: 3, y: 4 } });
    const moved = writeGraph(SRC, { ...graph, notes: [{ ...graph.notes[0], at: { x: 9, y: 9 } }] });
    expect(graphOf(moved).graph.notes).toEqual([{ text: "first", at: { x: 9, y: 9 } }]);
    expect(writeGraph(SRC, { ...graph, notes: [] })).not.toContain("notes:");
  });
});
