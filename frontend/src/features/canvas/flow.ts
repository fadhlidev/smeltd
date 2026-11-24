/**
 * Graph ⇄ xyflow: turns the edited graph into the nodes and edges the
 * canvas draws, and a drawn connection back into a link. Pure, so the
 * canvas component only wires these to the store.
 */
import type { Connection, Edge, Node } from "@xyflow/react";

import type { StepMetrics } from "@/features/runs";

import { noteId, type Size } from "./canvas-store";
import type { StepProblems } from "./validation";
import type { CatalogEntry } from "./catalog";
import { type Graph, type GraphKind, type GraphLink, linkKey, type Point, positionOf } from "./graph";
import {
  copiesOf,
  ERROR_HANDLE,
  errorRest,
  fanOut,
  isErrorLink,
  linkLabel,
  linkStyle,
  movementOf,
} from "./link-style";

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
  /** How many copies of the step run (`copies:`); above 1 shows an `xN` badge. */
  copies: number;
  /** Name of the failure output: `error` (pipeline) or `on failure` (workflow). */
  failure: string;
  /** The engine's problems with this step, badged on it; `null` when it has none. */
  problems: StepProblems | null;
  /** Counters of the step in the file's last run, shown under it; `null` before it ran. */
  metrics: StepMetrics | null;
  /** The step's breakpoint condition in words, marked on it; `null` without one. */
  breakpoint: string | null;
};

/** A drawn step. */
export type StepNode = Node<StepData, "step">;

/** What a drawn note shows, and where its text edits go. */
export type NoteData = {
  /** The note's text. */
  text: string;
  /** Takes the edited text (once editing ends). */
  onText: (text: string) => void;
};

/** A drawn sticky note. */
export type NoteNode = Node<NoteData, "note">;

/** Anything the canvas draws as a node. */
export type CanvasNode = StepNode | NoteNode;

/** The view state the drawing needs besides the graph. */
export type View = {
  /** Selected step ids. */
  selectedSteps: readonly string[];
  /** Selected note indexes. */
  selectedNotes: readonly number[];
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
 * link has both ends to attach to. `problems` (by step id) are badged on
 * their step, `metrics` (of the last run, by step id) shown under it, and
 * `breakpoints` (conditions in words, by step id) marked on it.
 */
export function toNodes(
  graph: Graph,
  view: View,
  catalog: ReadonlyMap<string, CatalogEntry>,
  problems: ReadonlyMap<string, StepProblems> = new Map(),
  metrics: ReadonlyMap<string, StepMetrics> = new Map(),
  breakpoints: ReadonlyMap<string, string> = new Map(),
): StepNode[] {
  const selected = new Set(view.selectedSteps);
  return graph.steps.map((s) => {
    const info = catalog.get(s.type) ?? null;
    const out = graph.links.filter((l) => l.from === s.id && !isErrorLink(graph.kind, l)).map((l) => l.port);
    const into = graph.links.filter((l) => l.to === s.id).map((l) => l.input);
    return {
      id: s.id,
      type: "step",
      position: view.dragging[s.id] ?? positionOf(graph, s.id),
      data: {
        type: s.type,
        info,
        ports: union(info?.outputs ?? [], out),
        inputs: union(info?.inputs ?? [], into),
        copies: copiesOf(s),
        failure: graph.kind === "Pipeline" ? "error" : "on failure",
        problems: problems.get(s.id) ?? null,
        metrics: metrics.get(s.id) ?? null,
        breakpoint: breakpoints.get(s.id) ?? null,
      },
      selected: selected.has(s.id),
      measured: view.measured[s.id],
      ariaLabel: `${s.id} (${s.type})`,
    };
  });
}

/**
 * The notes as xyflow nodes (ids from {@link noteId}), drawn under the
 * steps. `onText(index, text)` takes a note's edited text.
 */
export function toNoteNodes(graph: Graph, view: View, onText: (index: number, text: string) => void): NoteNode[] {
  const selected = new Set(view.selectedNotes);
  return graph.notes.map((n, i) => {
    const id = noteId(i);
    return {
      id,
      type: "note",
      position: view.dragging[id] ?? n.at,
      data: { text: n.text, onText: (text: string) => onText(i, text) },
      selected: selected.has(i),
      measured: view.measured[id],
      zIndex: -1,
      ariaLabel: `Note ${i + 1}`,
    };
  });
}

/**
 * The links as xyflow edges, keyed by {@link linkKey}. A named port or input
 * is the handle id, and failure links leave from {@link ERROR_HANDLE}. The
 * class says what the link carries (`smeltd-link-main|error|yes|no`) and,
 * when its output feeds several links, how records are shared
 * (`smeltd-link-copy|distribute`); the label says the same in words.
 */
export function toEdges(graph: Graph, view: View): Edge[] {
  const selected = new Set(view.selectedLinks);
  const steps = new Map(graph.steps.map((s) => [s.id, s]));
  return graph.links.map((l) => {
    const id = linkKey(l);
    const style = linkStyle(graph.kind, l);
    const shared =
      graph.kind === "Pipeline" && fanOut(graph.kind, graph.links, l) > 1 ? movementOf(steps.get(l.from)) : null;
    const label = linkLabel(style, graph.kind, l, shared);
    return {
      id,
      source: l.from,
      target: l.to,
      sourceHandle: isErrorLink(graph.kind, l) ? ERROR_HANDLE : l.port,
      targetHandle: l.input,
      label: label === "" ? undefined : label,
      className: ["smeltd-link", `smeltd-link-${style}`, shared ? `smeltd-link-${shared}` : null].filter(Boolean).join(" "),
      selected: selected.has(id),
    };
  });
}

/**
 * The link a drawn connection asks for: handle ids are the port and input
 * names, and one drawn from {@link ERROR_HANDLE} is a failure link of `kind`
 * (no port, `kind: error` or `when: on_failure`).
 */
export function connectionToLink(kind: GraphKind, c: Connection | Edge): GraphLink {
  const failure = c.sourceHandle === ERROR_HANDLE;
  return {
    from: c.source,
    to: c.target,
    port: failure ? null : (c.sourceHandle ?? null),
    input: c.targetHandle ?? null,
    rest: failure ? errorRest(kind) : {},
  };
}
