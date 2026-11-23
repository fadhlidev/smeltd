"use client";

/**
 * The YAML pane beside the canvas: the file's text as a save would write it,
 * editable. Both sides edit one store, so they stay in sync: a canvas edit
 * rewrites the text, and typed text that reads as a definition redraws the
 * canvas (as one undoable edit). Text that can't be read stays in the pane
 * with the reason; the canvas keeps the last text that could. The engine's
 * check marks problems in the text as you type.
 */
import { useEffect, useMemo, useState } from "react";
import { useStore } from "zustand";

import { YamlEditor } from "@/components/code";

import type { CanvasStore } from "./canvas-store";
import type { Graph } from "./graph";
import { problemsOf, useValidation } from "./validation";
import { parseGraph, writeGraph } from "./yaml-model";

/**
 * Text typed in the pane, with the store's graph right after it was taken.
 * While the graph is still that one, the pane shows the text as typed
 * (rewriting it from the graph would move the cursor and reformat).
 */
type Draft = { text: string; graph: Graph };

/**
 * What typing `text` does to `store`: text that reads as a definition of
 * the same kind becomes the store's text and graph; otherwise the store
 * keeps its graph and records why the text can't be used.
 */
export function applyText(store: CanvasStore, text: string): void {
  const parsed = parseGraph(text);
  const kind = store.getState().graph.kind;
  if ("error" in parsed) store.getState().setDraftError(parsed.error);
  else if (parsed.graph.kind !== kind)
    store.getState().setDraftError(`This editor shows a ${kind}: keep \`kind: ${kind}\`, or make a new file.`);
  else {
    store.getState().setText(text, parsed.graph);
    store.getState().setDraftError(null);
  }
}

/** The pane: the text (as typed, or written from the graph), its problems, and why it can't be read when it can't. */
export function YamlPane({ path, store }: { path: string; store: CanvasStore }) {
  const graph = useStore(store, (s) => s.graph);
  const source = useStore(store, (s) => s.source);
  const draftError = useStore(store, (s) => s.draftError);
  const [draft, setDraft] = useState<Draft | null>(null);
  const written = useMemo(() => writeGraph(source, graph), [source, graph]);
  const typed = draft !== null && draft.graph === graph;
  const text = typed ? draft.text : written;
  const validation = useValidation(text);
  const problems = useMemo(() => problemsOf(validation), [validation]);

  // The canvas moved on (edit, undo, reload): an unreadable draft is dropped with it.
  useEffect(() => {
    if (!typed) store.getState().setDraftError(null);
  }, [typed, store]);
  // Closing the pane drops an unreadable draft too, so saving isn't blocked by text no one sees.
  useEffect(() => () => store.getState().setDraftError(null), [store]);

  return (
    <section aria-label={`YAML of ${path}`} className="nokey flex min-h-0 w-[28rem] flex-none flex-col border-l">
      {draftError && (
        <p role="alert" className="border-b px-3 py-1.5 text-xs text-destructive">
          {draftError} The canvas shows the last text that could be read.
        </p>
      )}
      <div className="min-h-0 flex-1 overflow-hidden">
        <YamlEditor
          value={text}
          label={`YAML of ${path}`}
          problems={problems}
          onChange={(next) => {
            applyText(store, next);
            setDraft({ text: next, graph: store.getState().graph });
          }}
        />
      </div>
    </section>
  );
}
