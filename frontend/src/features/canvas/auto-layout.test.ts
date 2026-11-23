import fc from "fast-check";
import { describe, expect, it } from "vitest";

import { autoLayout, DEFAULT_SIZE } from "./auto-layout";
import type { Graph, GraphLink } from "./graph";

/** A link from `from` to `to`, nothing else set. */
const link = (from: string, to: string): GraphLink => ({ from, to, port: null, input: null, rest: {} });

/** A pipeline with steps `ids`, links `links` and positions `layout`. */
function graphOf(ids: string[], links: GraphLink[] = [], layout: Graph["layout"] = {}): Graph {
  return { kind: "Pipeline", steps: ids.map((id) => ({ id, type: "t", entry: { id, type: "t" } })), links, layout, notes: [] };
}

/** Whether two boxes at `a` and `b` of size `s` overlap. */
function overlap(a: { x: number; y: number }, b: { x: number; y: number }, s = DEFAULT_SIZE): boolean {
  return Math.abs(a.x - b.x) < s.width && Math.abs(a.y - b.y) < s.height;
}

describe("autoLayout", () => {
  it("places nothing for an empty graph", () => {
    expect(autoLayout(graphOf([]), {})).toEqual({});
  });

  it("puts each linked step right of its source, and starts at the old top-left", () => {
    const at = autoLayout(graphOf(["a", "b", "c"], [link("a", "b"), link("b", "c")], { a: { x: 500, y: 300 }, b: { x: 0, y: 900 }, c: { x: 700, y: 700 } }), {});
    expect(at.a.x).toBeLessThan(at.b.x);
    expect(at.b.x).toBeLessThan(at.c.x);
    expect(Math.min(at.a.x, at.b.x, at.c.x)).toBe(0);
    expect(Math.min(at.a.y, at.b.y, at.c.y)).toBe(300);
  });

  it("uses measured sizes: a wider step pushes the next column further", () => {
    const g = graphOf(["a", "b"], [link("a", "b")]);
    const narrow = autoLayout(g, {});
    const wide = autoLayout(g, { a: { width: 600, height: 56 } });
    expect(wide.b.x - wide.a.x).toBeGreaterThan(narrow.b.x - narrow.a.x);
  });

  it("lays out loops and repeated links without failing", () => {
    const at = autoLayout({ ...graphOf(["a", "b"], [link("a", "b"), link("b", "a"), link("a", "b")]), kind: "Workflow" }, {});
    expect(Object.keys(at).sort()).toEqual(["a", "b"]);
  });

  it("places every step on whole pixels, none overlapping", () => {
    fc.assert(
      fc.property(fc.uniqueArray(fc.stringMatching(/^[a-z]{1,4}$/), { maxLength: 10 }), fc.array(fc.tuple(fc.nat(), fc.nat()), { maxLength: 15 }), (ids, pairs) => {
        const links = ids.length === 0 ? [] : pairs.map(([a, b]) => link(ids[a % ids.length], ids[b % ids.length])).filter((l) => l.from !== l.to);
        const at = autoLayout(graphOf(ids, links), {});
        expect(Object.keys(at).sort()).toEqual([...ids].sort());
        const points = Object.values(at);
        for (const p of points) expect(Number.isInteger(p.x) && Number.isInteger(p.y)).toBe(true);
        points.forEach((p, i) => points.slice(i + 1).forEach((q) => expect(overlap(p, q)).toBe(false)));
      }),
    );
  });
});
