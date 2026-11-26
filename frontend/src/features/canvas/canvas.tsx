"use client";

import "@xyflow/react/dist/style.css";
import "./canvas.css";

import {
  Background,
  type Connection,
  Controls,
  type Edge,
  MiniMap,
  type OnDelete,
  ReactFlow,
  useReactFlow,
} from "@xyflow/react";
import { useQuery } from "@tanstack/react-query";
import { type DragEvent, useCallback, useMemo, useRef } from "react";
import { useHotkeys } from "react-hotkeys-hook";
import { useStore } from "zustand";
import { useShallow } from "zustand/react/shallow";

import type { StepMetrics } from "@/features/runs";

import type { CanvasStore } from "./canvas-store";
import { catalogQuery, type CatalogEntry } from "./catalog";
import { type CanvasNode, connectionToLink, toEdges, toNodes, toNoteNodes } from "./flow";
import type { StepProblems } from "./validation";
import { type Clip, linkProblem, type Point } from "./graph";
import { STEP_MIME } from "./palette";
import { NoteNodeView } from "./note-node";
import { StepNodeView } from "./step-node";

/** The custom node types: every step draws the same way, and so does every note. */
const NODE_TYPES = { step: StepNodeView, note: NoteNodeView };

/** Keys the canvas answers while it has focus, as one `useHotkeys` list. */
export const CANVAS_HOTKEYS = "mod+z, mod+shift+z, mod+y, mod+a, mod+c, mod+v";

/** Steps last copied, shared by every open canvas so a copy can be pasted into another file. */
let clipboard: Clip | null = null;

/** Empty catalog, while it loads. */
const NO_CATALOG: ReadonlyMap<string, CatalogEntry> = new Map();

/** No problems: the default while nothing has been checked. */
const NO_PROBLEMS: ReadonlyMap<string, StepProblems> = new Map();

/** No metrics: the default before any run. */
const NO_METRICS: ReadonlyMap<string, StepMetrics> = new Map();

/** No breakpoints: the default. */
const NO_BREAKPOINTS: ReadonlyMap<string, string> = new Map();

/**
 * The graph of one definition, editable: drag steps, connect their handles,
 * select (click, Shift+drag a box), delete (Backspace/Delete), copy/paste
 * (⌘/Ctrl+C/V), select all (⌘/Ctrl+A), undo/redo (⌘/Ctrl+Z, ⌘/Ctrl+Shift+Z
 * or ⌘/Ctrl+Y), and drop step types from the palette. Sticky notes sit
 * under the steps and move, select and delete like them. Must sit inside a
 * `ReactFlowProvider`. Light/dark follows the page theme (the `dark` class
 * on `<html>`), and colours come from the theme tokens (`canvas.css`).
 * `problems` (the engine's, by step id) are badged on their steps, and
 * `metrics` (of the file's last run, by step id) shown under them, and
 * `breakpoints` (conditions in words, by step id) marked on them.
 * `readOnly` shows the graph to look at only: pan and zoom, nothing moves,
 * links, deletes or reacts to the editing hotkeys.
 */
export function Canvas({
  store,
  label,
  problems = NO_PROBLEMS,
  metrics = NO_METRICS,
  breakpoints = NO_BREAKPOINTS,
  readOnly = false,
}: {
  store: CanvasStore;
  label: string;
  problems?: ReadonlyMap<string, StepProblems>;
  metrics?: ReadonlyMap<string, StepMetrics>;
  breakpoints?: ReadonlyMap<string, string>;
  readOnly?: boolean;
}) {
  const { graph, ...view } = useStore(
    store,
    useShallow((s) => ({
      graph: s.graph,
      selectedSteps: s.selectedSteps,
      selectedLinks: s.selectedLinks,
      selectedNotes: s.selectedNotes,
      dragging: s.dragging,
      measured: s.measured,
    })),
  );
  const { data: catalog } = useQuery(catalogQuery(graph.kind));
  const byType = useMemo(() => (catalog ? new Map(catalog.map((e) => [e.type, e])) : NO_CATALOG), [catalog]);
  const nodes = useMemo<CanvasNode[]>(
    () => [...toNoteNodes(graph, view, (i, text) => store.getState().noteText(i, text)), ...toNodes(graph, view, byType, problems, metrics, breakpoints)],
    [graph, view, byType, store, problems, metrics, breakpoints],
  );
  const edges = useMemo(() => toEdges(graph, view), [graph, view]);
  const { screenToFlowPosition } = useReactFlow();
  const box = useRef<HTMLDivElement | null>(null);

  const hotkeys = useHotkeys<HTMLDivElement>(CANVAS_HOTKEYS, (_, key) => runHotkey(store, key.keys?.[0], !!key.shift), {
    preventDefault: true,
    enabled: !readOnly,
  });
  /** Keeps both the hotkey scope and our own handle on the canvas box. */
  const setBox = useCallback(
    (el: HTMLDivElement | null) => {
      box.current = el;
      hotkeys(el);
    },
    [hotkeys],
  );

  /** Removes what the canvas deleted (selection + Backspace), as one edit. */
  const onDelete: OnDelete<CanvasNode, Edge> = ({ nodes: gone, edges: cut }) =>
    store.getState().remove(
      gone.map((n) => n.id),
      cut.map((e) => e.id),
    );
  /** Places a step type dropped from the palette where it was dropped. */
  const onDrop = (e: DragEvent) => {
    if (readOnly) return;
    const type = e.dataTransfer.getData(STEP_MIME);
    if (!type) return;
    e.preventDefault();
    store.getState().add(type, roundPoint(screenToFlowPosition({ x: e.clientX, y: e.clientY })));
  };

  return (
    <div
      ref={setBox}
      tabIndex={-1}
      role="group"
      aria-label={label}
      className="smeltd-canvas relative h-full min-h-0 w-full outline-none"
      // The pane swallows mousedown (to pan), so focus never lands here by itself:
      // take it, so the hotkeys (scoped to this box) work after a click.
      onPointerDownCapture={(e) => {
        if (!e.currentTarget.contains(document.activeElement)) e.currentTarget.focus({ preventScroll: true });
      }}
      onDragOver={(e) => {
        if (readOnly || !e.dataTransfer.types.includes(STEP_MIME)) return;
        e.preventDefault();
        e.dataTransfer.dropEffect = "copy";
      }}
      onDrop={onDrop}
    >
      <ReactFlow<CanvasNode, Edge>
        nodes={nodes}
        edges={edges}
        nodeTypes={NODE_TYPES}
        onNodesChange={store.getState().nodesChanged}
        onEdgesChange={store.getState().linksChanged}
        onConnect={(c: Connection) => store.getState().link(connectionToLink(store.getState().graph.kind, c))}
        isValidConnection={(c) => linkProblem(store.getState().graph, connectionToLink(store.getState().graph.kind, c)) === null}
        onDelete={onDelete}
        deleteKeyCode={readOnly ? null : ["Backspace", "Delete"]}
        nodesDraggable={!readOnly}
        nodesConnectable={!readOnly}
        elementsSelectable={!readOnly}
        fitView
        proOptions={{ hideAttribution: true }}
      >
        <Background />
        <Controls showInteractive={false} />
        <MiniMap pannable zoomable />
      </ReactFlow>
    </div>
  );
}

/** `p` on whole pixels, as the file keeps positions; a coordinate that isn't a number becomes 0. */
function roundPoint(p: Point): Point {
  /** `n` rounded, or 0 when it isn't finite. */
  const whole = (n: number) => (Number.isFinite(n) ? Math.round(n) : 0);
  return { x: whole(p.x), y: whole(p.y) };
}

/**
 * Runs the canvas hotkey whose main key is `key` (`z`, `y`, `a`, `c`, `v`),
 * with Shift when `shift`. Exported for tests: jsdom can't drive the canvas.
 */
export function runHotkey(store: CanvasStore, key: string | undefined, shift: boolean): void {
  const s = store.getState();
  const history = store.temporal.getState();
  if (key === "z" && !shift) history.undo();
  else if ((key === "z" && shift) || key === "y") history.redo();
  else if (key === "a") s.selectAll();
  else if (key === "c") clipboard = s.copySelection() ?? clipboard;
  else if (key === "v" && clipboard) s.paste(clipboard);
}

/**
 * Where a step added without a drop target goes: the middle of the view,
 * given the canvas box and the screen→flow conversion.
 */
export function middleOf(el: HTMLElement | null, toFlow: (p: Point) => Point): Point {
  const r = el?.getBoundingClientRect();
  return roundPoint(toFlow({ x: (r?.left ?? 0) + (r?.width ?? 0) / 2, y: (r?.top ?? 0) + (r?.height ?? 0) / 2 }));
}
