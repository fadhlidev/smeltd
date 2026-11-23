/**
 * Auto-layout: places the steps left to right along their links, so a
 * graph read from a hand-written file (or grown messy) becomes readable in
 * one click. The ranking and crossing reduction come from dagre; this file
 * only feeds it the graph and reads the places back.
 */
import dagre from "@dagrejs/dagre";

import type { Size } from "./canvas-store";
import { type Graph, type Point, positionOf } from "./graph";

/** Box assumed for a step the canvas hasn't measured yet (roughly a one-line step). */
export const DEFAULT_SIZE: Size = { width: 180, height: 56 };

/** Gaps between ranks (columns) and between steps in one rank, in pixels. */
const GAP = { rank: 80, step: 40 };

/**
 * Top-left positions, by step id, that lay `graph` out left to right:
 * every link points rightwards where it can (a workflow loop can't), and
 * steps in one column don't overlap. `sizes` are the measured boxes;
 * missing ones count as {@link DEFAULT_SIZE}. The result starts where the
 * graph's top-left step was, so the view doesn't jump away.
 */
export function autoLayout(graph: Graph, sizes: Readonly<Record<string, Size>>): Record<string, Point> {
  if (graph.steps.length === 0) return {};
  const g = new dagre.graphlib.Graph({ multigraph: true });
  g.setGraph({ rankdir: "LR", ranksep: GAP.rank, nodesep: GAP.step });
  g.setDefaultEdgeLabel(() => ({}));
  for (const s of graph.steps) g.setNode(s.id, { ...(sizes[s.id] ?? DEFAULT_SIZE) });
  graph.links.forEach((l, i) => g.setEdge(l.from, l.to, {}, String(i)));
  dagre.layout(g);

  // dagre gives centres; the canvas places boxes by their top-left corner.
  const placed = graph.steps.map((s) => {
    const n = g.node(s.id);
    return { id: s.id, x: n.x - n.width / 2, y: n.y - n.height / 2 };
  });
  const origin = corner(graph.steps.map((s) => positionOf(graph, s.id)));
  const from = corner(placed);
  return Object.fromEntries(
    placed.map((p) => [p.id, { x: Math.round(p.x - from.x + origin.x), y: Math.round(p.y - from.y + origin.y) }]),
  );
}

/** Smallest x and smallest y over `points` (not empty). */
function corner(points: readonly Point[]): Point {
  return { x: Math.min(...points.map((p) => p.x)), y: Math.min(...points.map((p) => p.y)) };
}
