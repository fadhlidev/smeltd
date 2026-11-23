import { describe, expect, it } from "vitest";

import { middleOf, runHotkey } from "./canvas";
import { createCanvasStore } from "./canvas-store";
import type { Graph } from "./graph";

/** A pipeline with one step `a` at (0, 0). */
const START: Graph = {
  kind: "Pipeline",
  steps: [{ id: "a", type: "t", entry: { id: "a", type: "t" } }],
  links: [],
  layout: { a: { x: 0, y: 0 } },
  notes: [],
};

/** The step ids of `store`'s graph. */
function ids(store: ReturnType<typeof createCanvasStore>) {
  return store.getState().graph.steps.map((s) => s.id);
}

describe("runHotkey", () => {
  it("undoes, redoes with Shift+Z or Y, and ignores other keys", () => {
    const store = createCanvasStore(START);
    store.getState().add("t", { x: 1, y: 1 });
    runHotkey(store, "z", false);
    expect(ids(store)).toEqual(["a"]);
    runHotkey(store, "z", true);
    expect(ids(store)).toEqual(["a", "t"]);
    runHotkey(store, "z", false);
    runHotkey(store, "y", false);
    expect(ids(store)).toEqual(["a", "t"]);
    runHotkey(store, "q", false);
    runHotkey(store, undefined, false);
    expect(ids(store)).toEqual(["a", "t"]);
  });

  it("selects all, copies, and pastes the copy", () => {
    const store = createCanvasStore(START);
    runHotkey(store, "a", false);
    expect(store.getState().selectedSteps).toEqual(["a"]);
    runHotkey(store, "c", false);
    runHotkey(store, "v", false);
    expect(ids(store)).toHaveLength(2);
    // Copying nothing keeps the last copy.
    store.getState().load(START, "");
    runHotkey(store, "c", false);
    runHotkey(store, "v", false);
    expect(ids(store)).toHaveLength(2);
  });
});

describe("middleOf", () => {
  it("converts the middle of the box, on whole pixels", () => {
    const el = { getBoundingClientRect: () => ({ left: 10, top: 20, width: 101, height: 50 }) } as HTMLElement;
    expect(middleOf(el, (p) => ({ x: p.x / 2, y: p.y }))).toEqual({ x: 30, y: 45 });
  });

  it("falls back to the origin without a box, and to 0 for a non-number", () => {
    expect(middleOf(null, (p) => p)).toEqual({ x: 0, y: 0 });
    expect(middleOf(null, () => ({ x: Number.NaN, y: Infinity }))).toEqual({ x: 0, y: 0 });
  });
});
