/**
 * State of one open canvas: the graph being edited (with undo/redo history)
 * and what only the view needs (selection, positions mid-drag, measured
 * sizes). Only graph edits enter the history, so selecting or dragging
 * doesn't fill it; a drag becomes one step when it ends.
 */
import type { EdgeChangeset, NodeChangeset } from "@xyflow/react";
import { temporal } from "zundo";
import { createStore } from "zustand";

import { autoLayout } from "./auto-layout";
import {
  addNote,
  addStep,
  type Clip,
  connect,
  copy,
  editNote,
  type Graph,
  type GraphLink,
  linkKey,
  move,
  paste,
  type Point,
  remove,
  removeNotes,
  setConfig,
} from "./graph";

/** Prefix of a note's id on the canvas (`smeltd:note:<index>`), so notes and steps share one node list. */
export const NOTE_PREFIX = "smeltd:note:";

/** The canvas id of note `index`. */
export function noteId(index: number): string {
  return `${NOTE_PREFIX}${index}`;
}

/** The note index a canvas id names, or `null` when it names a step. */
export function noteIndex(id: string): number | null {
  if (!id.startsWith(NOTE_PREFIX)) return null;
  const n = Number(id.slice(NOTE_PREFIX.length));
  return Number.isInteger(n) && n >= 0 ? n : null;
}

/** Width and height a step's box was measured at. */
export type Size = { width: number; height: number };

/** The canvas state and the edits it supports. */
export type CanvasState = {
  /** The graph as edited, what gets saved. */
  graph: Graph;
  /** The graph as last read or saved; differs from `graph` when there are unsaved edits. */
  saved: Graph;
  /**
   * The text the graph is written into on save: the file as read, or the
   * text last typed in the YAML editor. It carries what the canvas doesn't
   * show (name, params, comments).
   */
  source: string;
  /** `source` as last read or saved. */
  savedSource: string;
  /** Why the text in the YAML editor can't be read, while it can't; the canvas shows the last text that could. */
  draftError: string | null;
  /** Ids of the selected steps. */
  selectedSteps: string[];
  /** Indexes of the selected notes. */
  selectedNotes: number[];
  /** {@link linkKey}s of the selected links. */
  selectedLinks: string[];
  /** Positions of steps being dragged, until the drag ends. */
  dragging: Record<string, Point>;
  /** Box sizes the canvas measured, by step id. */
  measured: Record<string, Size>;
  /** Swaps in a graph read from the file `source`, as saved (another file version). */
  load: (graph: Graph, source: string) => void;
  /** Records that `graph` written into `source` is now what the file holds. */
  markSaved: (graph: Graph, source: string) => void;
  /** Takes text typed in the YAML editor and the graph read from it, as one edit; the same text is a no-op. */
  setText: (source: string, graph: Graph) => void;
  /** Records whether the YAML editor's text can be read (`null`) or why not. */
  setDraftError: (error: string | null) => void;
  /** Applies the canvas's node changes: drag, resize measurement and selection. */
  nodesChanged: (changes: NodeChangeset) => void;
  /** Applies the canvas's link changes: selection only. */
  linksChanged: (changes: EdgeChangeset) => void;
  /** Adds a step of `type` at `at` and selects it alone. */
  add: (type: string, at: Point) => void;
  /** Adds `link` when it is allowed. */
  link: (link: GraphLink) => void;
  /** Removes the steps `ids` (with their links) and the links `linkKeys`, as one edit. */
  remove: (ids: string[], linkKeys: string[]) => void;
  /** Selects every step and link. */
  selectAll: () => void;
  /** The selected steps and the links between them, to paste later. */
  copySelection: () => Clip | null;
  /** Pastes `clip` and selects what was pasted. */
  paste: (clip: Clip) => void;
  /** Sets the config keys of step `id` (the config form's edits); a no-op edit adds no undo step. */
  configure: (id: string, config: Record<string, unknown>) => void;
  /** Lays every step out left to right along its links (measured sizes), as one edit. */
  arrange: () => void;
  /** Adds an empty note at `at` and selects it alone. */
  note: (at: Point) => void;
  /** Sets the text of note `index`; the same text adds no undo step. */
  noteText: (index: number, text: string) => void;
  /** Removes the notes at `indexes`, as one edit. */
  removeNotes: (indexes: number[]) => void;
};

/** How many edits undo can go back. */
export const HISTORY_LIMIT = 100;

/** Reads the drag end positions out of `changes` and the in-flight ones into `dragging`. */
function readDrag(changes: NodeChangeset, dragging: Record<string, Point>) {
  const next = { ...dragging };
  const ended: Record<string, Point> = {};
  for (const c of changes) {
    if (c.type !== "position" || !c.position) continue;
    if (c.dragging) next[c.id] = c.position;
    else {
      // A drag end, or a keyboard nudge (no drag at all): either way the place is final.
      ended[c.id] = c.position;
      delete next[c.id];
    }
  }
  return { next, ended };
}

/** Applies `select` changes to the ids in `current`, keeping order stable. */
function readSelection(changes: Iterable<{ type: string; id: string; selected?: boolean }>, current: string[]): string[] {
  const set = new Set(current);
  for (const c of changes) {
    if (c.type !== "select") continue;
    if (c.selected) set.add(c.id);
    else set.delete(c.id);
  }
  return set.size === current.length && current.every((id) => set.has(id)) ? current : [...set];
}

/** Applies `select` changes of notes to the note indexes in `current`. */
function readNoteSelection(changes: NodeChangeset, current: number[]): number[] {
  const picked = [...changes].flatMap((c) => {
    if (c.type !== "select") return [];
    const i = noteIndex(c.id);
    return i === null ? [] : [{ type: "select", id: String(i), selected: c.selected }];
  });
  if (picked.length === 0) return current;
  const next = readSelection(picked, current.map(String)).map(Number);
  return next.length === current.length && next.every((n, i) => n === current[i]) ? current : next;
}

/** Sets the dropped positions in `ended`: notes by their canvas id, steps by theirs. */
function placeAll(graph: Graph, ended: Record<string, Point>): Graph {
  const steps: Record<string, Point> = {};
  let next = graph;
  for (const [id, p] of Object.entries(ended)) {
    const i = noteIndex(id);
    if (i === null) steps[id] = p;
    else next = editNote(next, i, { at: p });
  }
  return Object.keys(steps).length > 0 ? move(next, steps) : next;
}

/** Reads measured sizes out of `changes`; returns `measured` itself when none changed. */
function readSizes(changes: NodeChangeset, measured: Record<string, Size>): Record<string, Size> {
  let next = measured;
  for (const c of changes) {
    if (c.type !== "dimensions" || !c.dimensions) continue;
    const old = next[c.id];
    if (old && old.width === c.dimensions.width && old.height === c.dimensions.height) continue;
    if (next === measured) next = { ...measured };
    next[c.id] = c.dimensions;
  }
  return next;
}

/** Whether there are unsaved edits: the graph or the text it goes into differ from the file's. */
export function isDirty(s: Pick<CanvasState, "graph" | "saved" | "source" | "savedSource">): boolean {
  return s.graph !== s.saved || s.source !== s.savedSource;
}

/**
 * A new store for one canvas, starting from `graph` read from `source`. The
 * `temporal` part (zundo) records past graphs and texts:
 * `store.temporal.getState().undo()`.
 */
export function createCanvasStore(graph: Graph, source = "") {
  return createStore<CanvasState>()(
    temporal(
      (set, get) => ({
        graph,
        saved: graph,
        source,
        savedSource: source,
        draftError: null,
        selectedSteps: [],
        selectedLinks: [],
        selectedNotes: [],
        dragging: {},
        measured: {},
        load: (next, text) =>
          set({
            graph: next,
            saved: next,
            source: text,
            savedSource: text,
            draftError: null,
            selectedSteps: [],
            selectedLinks: [],
            selectedNotes: [],
            dragging: {},
          }),
        markSaved: (next, text) => set({ saved: next, savedSource: text }),
        setText: (text, next) => {
          if (text === get().source) return;
          const ids = new Set(next.steps.map((st) => st.id));
          const keys = new Set(next.links.map(linkKey));
          set((s) => ({
            source: text,
            graph: next,
            selectedSteps: s.selectedSteps.filter((id) => ids.has(id)),
            selectedLinks: s.selectedLinks.filter((k) => keys.has(k)),
            selectedNotes: s.selectedNotes.filter((i) => i < next.notes.length),
          }));
        },
        setDraftError: (error) => {
          if (error !== get().draftError) set({ draftError: error });
        },
        nodesChanged: (changes) => {
          const s = get();
          const { next, ended } = readDrag(changes, s.dragging);
          const moved = Object.keys(ended).length > 0;
          set({
            dragging: moved || Object.keys(next).length > 0 || Object.keys(s.dragging).length > 0 ? next : s.dragging,
            measured: readSizes(changes, s.measured),
            selectedSteps: readSelection(
              [...changes].filter((c) => !("id" in c) || noteIndex(c.id) === null),
              s.selectedSteps,
            ),
            selectedNotes: readNoteSelection(changes, s.selectedNotes),
            ...(moved ? { graph: placeAll(s.graph, ended) } : {}),
          });
        },
        linksChanged: (changes) => set((s) => ({ selectedLinks: readSelection(changes, s.selectedLinks) })),
        add: (type, at) => {
          const { graph: next, id } = addStep(get().graph, type, at);
          set({ graph: next, selectedSteps: [id], selectedLinks: [] });
        },
        link: (l) => {
          const next = connect(get().graph, l);
          if (next !== get().graph) set({ graph: next });
        },
        remove: (ids, linkKeys) => {
          const notes = ids.map(noteIndex).filter((n): n is number => n !== null);
          const steps = ids.filter((id) => noteIndex(id) === null);
          const next = removeNotes(remove(get().graph, new Set(steps), new Set(linkKeys)), new Set(notes));
          if (next === get().graph) return;
          set((s) => ({
            graph: next,
            selectedSteps: s.selectedSteps.filter((id) => !ids.includes(id)),
            selectedLinks: s.selectedLinks.filter((k) => !linkKeys.includes(k)),
            selectedNotes: notes.length > 0 ? [] : s.selectedNotes,
          }));
        },
        selectAll: () => {
          const g = get().graph;
          set({ selectedSteps: g.steps.map((s) => s.id), selectedLinks: g.links.map(linkKey) });
        },
        copySelection: () => {
          const ids = get().selectedSteps;
          return ids.length === 0 ? null : copy(get().graph, new Set(ids));
        },
        paste: (clip) => {
          const { graph: next, ids } = paste(get().graph, clip);
          set({ graph: next, selectedSteps: ids, selectedLinks: [] });
        },
        configure: (id, config) => {
          const next = setConfig(get().graph, id, config);
          if (next !== get().graph) set({ graph: next });
        },
        arrange: () => {
          const g = get().graph;
          if (g.steps.length > 0) set({ graph: move(g, autoLayout(g, get().measured)) });
        },
        note: (at) => {
          const { graph: next, index } = addNote(get().graph, "", at);
          set({ graph: next, selectedNotes: [index], selectedSteps: [], selectedLinks: [] });
        },
        noteText: (index, text) => {
          const next = editNote(get().graph, index, { text });
          if (next !== get().graph) set({ graph: next });
        },
        removeNotes: (indexes) => {
          const next = removeNotes(get().graph, new Set(indexes));
          if (next !== get().graph) set({ graph: next, selectedNotes: [] });
        },
      }),
      {
        // Only the graph and its text are history; selection and drags add no step.
        partialize: (s) => ({ graph: s.graph, source: s.source }),
        equality: (a, b) => a.graph === b.graph && a.source === b.source,
        limit: HISTORY_LIMIT,
      },
    ),
  );
}

/** A canvas store, as {@link createCanvasStore} makes it. */
export type CanvasStore = ReturnType<typeof createCanvasStore>;

/**
 * Loads `graph` read from `source` (the file changed underneath, e.g. saved
 * from elsewhere) and starts a fresh history, since old steps belong to
 * another version.
 */
export function reloadCanvas(store: CanvasStore, graph: Graph, source: string): void {
  store.getState().load(graph, source);
  store.temporal.getState().clear();
}
