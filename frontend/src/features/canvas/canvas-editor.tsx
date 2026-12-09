"use client";

import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ReactFlowProvider, useReactFlow } from "@xyflow/react";
import { FileCode2, Network, PanelLeft, Redo2, Save, StickyNote, Undo2 } from "lucide-react";
import { type KeyboardEvent, type ReactNode, useEffect, useMemo, useRef, useState } from "react";
import { toast } from "sonner";
import { useStore } from "zustand";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { type FileContent, saveFile, type WrittenFile } from "@/lib/smeltd/files";
import {
  activeBreakpoints,
  BreakpointDialog,
  describeBreakpoint,
  NO_SETTINGS,
  previewRequest,
  RunControls,
  RunPanel,
  RunPanelToggle,
  usePanelStore,
  useRunStore,
  useStepMetrics,
} from "@/features/runs";
import { errorMessage } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { Canvas, middleOf } from "./canvas";
import { type StepActions, StepActionsContext } from "./step-actions";
import { type CanvasStore, createCanvasStore, isDirty, reloadCanvas } from "./canvas-store";
import { type Graph, type Point, positionOf } from "./graph";
import { Palette } from "./palette";
import { PropertiesPanel } from "./properties-panel";
import { firstError, problemsByStep, useValidation } from "./validation";
import { YamlPane } from "./yaml-pane";
import { writeGraph } from "./yaml-model";

/** What a save sends: the graph written into the text it was read from, and that text's ETag. */
type SaveRequest = { graph: Graph; source: string; etag: string | null };

/**
 * Editor for one Pipeline or Workflow file: palette on the left, canvas in
 * the middle, the YAML beside it on demand, a toolbar with undo/redo and
 * save (⌘/Ctrl+S). `graph` is what `file` holds. Saving writes the graph
 * back into the text (the file's, or the one typed in the YAML pane), so
 * comments and untouched entries stay as written, and only if the file is
 * still the version read (otherwise it says so and keeps the edits).
 */
export function CanvasEditor({ path, file, graph }: { path: string; file: FileContent; graph: Graph }) {
  const [store] = useState(() => createCanvasStore(graph, file.content));
  // ETag of the version the canvas shows. A save from here moves it along
  // (the canvas already shows that graph, and keeps its undo history); any
  // other new version replaces the canvas, unless there are unsaved edits.
  const shown = useRef(file.etag);
  const save = useSave(path, file, store, (etag) => (shown.current = etag));
  useEffect(() => {
    if (shown.current === file.etag) return;
    shown.current = file.etag;
    if (!isDirty(store.getState())) reloadCanvas(store, graph, file.content);
  }, [file.etag, file.content, graph, store]);

  return (
    <ReactFlowProvider>
      <EditorBody path={path} store={store} save={save} />
    </ReactFlowProvider>
  );
}

/**
 * The editor inside the canvas provider (it needs the viewport to place
 * steps): palette, canvas, the YAML pane when open, and the selected
 * step's properties. The engine checks the text the file would hold now
 * (debounced) and the canvas badges each step's problems; the last run's
 * counters show under each step, live while it runs; the run panel below
 * holds its log and node previews (right-click a step to preview it, or to
 * give it a breakpoint: the next runs pause there).
 */
function EditorBody({ path, store, save }: { path: string; store: CanvasStore; save: ReturnType<typeof useSave> }) {
  const [showPalette, setShowPalette] = useState(true);
  const [showYaml, setShowYaml] = useState(false);
  const box = useRef<HTMLDivElement | null>(null);
  const { screenToFlowPosition } = useReactFlow();
  const kind = useStore(store, (s) => s.graph.kind);
  const source = useStore(store, (s) => s.source);
  const graph = useStore(store, (s) => s.graph);
  // The text the file would hold now: canvas edits reach `source` only on save.
  const text = useMemo(() => writeGraph(source, graph), [source, graph]);
  const validation = useValidation(text);
  const problems = useMemo(() => problemsByStep(validation), [validation]);
  const blocked = firstError(validation);
  const metrics = useStepMetrics(path);
  const stepIds = useMemo(() => (kind === "Pipeline" ? graph.steps.map((s) => s.id) : null), [kind, graph]);
  const [editing, setEditing] = useState<string | null>(null);
  const allBreakpoints = useRunStore((s) => s.breakpoints[path]);
  const breakpoints = useMemo(() => activeBreakpoints(allBreakpoints, stepIds), [allBreakpoints, stepIds]);
  const marks = useMemo(() => new Map(breakpoints.map((b) => [b.step, describeBreakpoint(b)])), [breakpoints]);
  const actions = useMemo<StepActions>(
    () => (kind === "Pipeline" ? { preview: (id, errors) => previewStep(path, text, id, errors), breakpoint: setEditing } : {}),
    [kind, path, text],
  );
  return (
    <div className="flex h-full min-h-0 flex-col overflow-hidden">
      <Toolbar
        path={path}
        store={store}
        saving={save.isPending}
        onSave={() => save.mutate()}
        showPalette={showPalette}
        onTogglePalette={() => setShowPalette((v) => !v)}
        showYaml={showYaml}
        onToggleYaml={() => setShowYaml((v) => !v)}
      >
        <RunPanelToggle />
        <RunControls path={path} text={text} blocked={blocked} breakpoints={breakpoints} />
      </Toolbar>
      <div className="flex min-h-0 flex-1 overflow-hidden" onKeyDown={(e) => saveKey(e, () => save.mutate())}>
        {showPalette && (
          <aside className="flex w-60 flex-none flex-col overflow-hidden border-r">
            <Palette kind={kind} onPick={(type) => store.getState().add(type, middleOf(box.current, screenToFlowPosition))} />
          </aside>
        )}
        <div ref={box} className="min-h-0 min-w-0 flex-1">
          <StepActionsContext value={actions}>
            <Canvas store={store} label={`Canvas of ${path}`} problems={problems} metrics={metrics} breakpoints={marks} />
          </StepActionsContext>
        </div>
        {showYaml && <YamlPane path={path} store={store} />}
        <PropertiesPanel store={store} />
      </div>
      <RunPanel path={path} text={text} steps={stepIds} />
      <BreakpointDialog path={path} step={editing} onClose={() => setEditing(null)} />
    </div>
  );
}

/**
 * Opens the run panel on the preview of step `id` of `path` (text `text`)
 * with the file's run settings; a toast says why when it can't (a required
 * parameter has no value).
 */
function previewStep(path: string, text: string, id: string, errors: boolean) {
  const settings = useRunStore.getState().settings[path] ?? NO_SETTINGS;
  try {
    usePanelStore.getState().preview(path, previewRequest(path, text, settings, id, errors));
  } catch (err) {
    toast.error(errorMessage(err));
  }
}

/** Runs `save` on ⌘/Ctrl+S instead of the browser's "save page". */
function saveKey(e: KeyboardEvent, save: () => void) {
  if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
    e.preventDefault();
    save();
  }
}

/**
 * Saves the store's graph into `file` (conditional on its ETag). On success
 * the store records the graph as saved and the file query gets the new text
 * and ETag, so the next save builds on them. On failure a toast says why;
 * a 412 means the file changed elsewhere, and the edits stay for a retry.
 * `onSaved` gets the new ETag before the file query hears of it.
 */
function useSave(path: string, file: FileContent, store: CanvasStore, onSaved: (etag: string) => void) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: async (): Promise<SaveRequest & { written: WrittenFile; text: string }> => {
      const req = { graph: store.getState().graph, source: store.getState().source, etag: file.etag };
      const text = writeGraph(req.source, req.graph);
      return { ...req, text, written: await saveFile(path, text, req.etag) };
    },
    onSuccess: ({ graph, source, text, written }) => {
      store.getState().markSaved(graph, source);
      onSaved(written.etag);
      client.setQueryData<FileContent>(smeltdKeys.file(path), { content: text, etag: written.etag });
      toast.success(`Saved ${path}`);
    },
    onError: (err) => toast.error(saveError(err)),
  });
}

/** The message for a failed save; a 412 gets one that says what to do. */
export function saveError(err: unknown): string {
  const status = (err as { response?: { status?: number } } | null)?.response?.status;
  return status === 412
    ? "The file changed since it was opened. Copy your changes, then reopen the file."
    : `Couldn't save: ${errorMessage(err)}`;
}

/** Props of {@link Toolbar}. */
type ToolbarProps = {
  path: string;
  store: CanvasStore;
  saving: boolean;
  onSave: () => void;
  /** Whether the step palette is open. */
  showPalette: boolean;
  onTogglePalette: () => void;
  /** Whether the YAML pane is open. */
  showYaml: boolean;
  onToggleYaml: () => void;
  /** Run controls, at the end. */
  children?: ReactNode;
};

/**
 * Palette toggle, undo, redo, arrange, note, YAML and save buttons, then `children` (the run controls), with an "unsaved" badge while edits are
 * pending. Save waits while the typed YAML can't be read: the canvas would
 * write the last text that could, not what is on screen.
 */
function Toolbar({ path, store, saving, onSave, showPalette, onTogglePalette, showYaml, onToggleYaml, children }: ToolbarProps) {
  const dirty = useStore(store, isDirty);
  const unreadable = useStore(store, (s) => s.draftError !== null);
  const canUndo = useStore(store.temporal, (t) => t.pastStates.length > 0);
  const canRedo = useStore(store.temporal, (t) => t.futureStates.length > 0);
  const empty = useStore(store, (s) => s.graph.steps.length === 0);
  return (
    <div role="toolbar" aria-label={`${path} actions`} className="flex h-9 flex-none items-center gap-1 border-b px-2">
      <Button
        variant={showPalette ? "secondary" : "ghost"}
        size="icon-sm"
        aria-label="Toggle palette"
        aria-pressed={showPalette}
        title={showPalette ? "Hide palette" : "Show palette"}
        onClick={onTogglePalette}
      >
        <PanelLeft />
      </Button>
      <Button variant="ghost" size="icon-sm" aria-label="Undo" title="Undo (Ctrl+Z)" disabled={!canUndo} onClick={() => store.temporal.getState().undo()}>
        <Undo2 />
      </Button>
      <Button variant="ghost" size="icon-sm" aria-label="Redo" title="Redo (Ctrl+Shift+Z)" disabled={!canRedo} onClick={() => store.temporal.getState().redo()}>
        <Redo2 />
      </Button>
      <Button variant="ghost" size="sm" disabled={empty} onClick={() => store.getState().arrange()} title="Lay the steps out left to right along their links">
        <Network /> Arrange
      </Button>
      <Button variant="ghost" size="sm" onClick={() => store.getState().note(freeSpot(store.getState().graph))} title="Add a sticky note below the graph">
        <StickyNote /> Note
      </Button>
      <span className="flex-1" />
      {dirty && <Badge variant="secondary">Unsaved</Badge>}
      <Button variant={showYaml ? "secondary" : "ghost"} size="sm" aria-pressed={showYaml} onClick={onToggleYaml} title="Show the file's YAML beside the canvas">
        <FileCode2 /> YAML
      </Button>
      <Button
        variant="ghost"
        size="sm"
        disabled={!dirty || saving || unreadable}
        onClick={onSave}
        title={unreadable ? "Fix the YAML first: it can't be read" : "Save (Ctrl+S)"}
      >
        <Save /> {saving ? "Saving…" : "Save"}
      </Button>
      {children}
    </div>
  );
}

/** Where a new note goes: under everything already on the canvas, left-aligned with it (origin when empty). */
export function freeSpot(graph: Graph): Point {
  const points = [...graph.steps.map((s) => positionOf(graph, s.id)), ...graph.notes.map((n) => n.at)];
  if (points.length === 0) return { x: 0, y: 0 };
  return { x: Math.min(...points.map((p) => p.x)), y: Math.max(...points.map((p) => p.y)) + 120 };
}
