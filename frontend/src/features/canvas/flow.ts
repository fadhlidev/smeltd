/**
 * Graph ⇄ xyflow: turns the edited graph into the nodes and edges the
 * canvas draws, and a drawn connection back into a link. Pure, so the
 * canvas component only wires these to the store.
 */
import type { Connection, Edge, Node } from "@xyflow/react";

import type { Size } from "./canvas-store";
import type { CatalogEntry } from "./catalog";
import { type Graph, type GraphLink, linkKey, type Point, positionOf } from "./graph";

/** What a drawn step shows: its type, catalog entry and connection points. */
export type StepData = {
  /** Registry id, the `type:` value. */
  type: string;
  /** Catalog entry of the type; `null` while loading or for an unknown type. */
  info: CatalogEntry | null;
  /** Named output ports; empty means one unnamed (main) output. */
  ports: string[];
  /** Named info inputs, drawn besides the main input. */
  inputs: string[];
};

/** A drawn step. */
export type StepNode = Node<StepData, "step">;

/** The view state the drawing needs besides the graph. */
export type View = {
  /** Selected step ids. */
  selectedSteps: readonly string[];
  /** Selected link keys. */
  selectedLinks: readonly string[];
  /** Positions of steps mid-drag. */
  dragging: Record<string, Point>;
  /** Measured box sizes; xyflow shows a node only once it has one. */
  measured: Record<string, Size>;
};

/** `declared` followed by the names in `used` it lacks, each once. */
function union(declared: readonly string[], used: Iterable<string | null>): string[] {
  const all = [...declared];
  for (const name of used) if (name !== null && !all.includes(name)) all.push(name);
  return all;
}

/**
 * The steps as xyflow nodes: placed (mid-drag position first), selected and
 * measured. Connection points are the catalog's plus any the file's links
 * already use (ports that depend on config, like switch cases), so every
 * link has both ends to attach to.
 */
export function toNodes(graph: Graph, view: View, catalog: ReadonlyMap<string, CatalogEntry>): StepNode[] {
  const selected = new Set(view.selectedSteps);
  return graph.steps.map((s) => {
    const info = catalog.get(s.type) ?? null;
    const out = graph.links.filter((l) => l.from === s.id).map((l) => l.port);
    const into = graph.links.filter((l) => l.to === s.id).map((l) => l.input);
    return {
      id: s.id,
      type: "step",
      position: view.dragging[s.id] ?? positionOf(graph, s.id),
      data: { type: s.type, info, ports: union(info?.outputs ?? [], out), inputs: union(info?.inputs ?? [], into) },
      selected: selected.has(s.id),
      measured: view.measured[s.id],
      ariaLabel: `${s.id} (${s.type})`,
    };
  });
}

/** The links as xyflow edges, keyed by {@link linkKey}; a named port or input is the handle id. */
export function toEdges(graph: Graph, view: View): Edge[] {
  const selected = new Set(view.selectedLinks);
  return graph.links.map((l) => {
    const id = linkKey(l);
    return {
      id,
      source: l.from,
      target: l.to,
      sourceHandle: l.port,
      targetHandle: l.input,
      label: l.port ?? undefined,
      selected: selected.has(id),
    };
  });
}

/** The link a drawn connection asks for: handle ids are the port and input names. */
export function connectionToLink(c: Connection | Edge): GraphLink {
  return { from: c.source, to: c.target, port: c.sourceHandle ?? null, input: c.targetHandle ?? null, rest: {} };
}
