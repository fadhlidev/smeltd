"use client";

import type { NodeProps } from "@xyflow/react";
import { useState } from "react";

import type { NoteNode } from "./flow";

/**
 * A sticky note on the canvas: its text, shown as written. Double-click (or
 * Enter while it is focused) edits the text in place; leaving the field or
 * ⌘/Ctrl+Enter keeps it, Escape drops the edit. While editing, keys go to
 * the field, not the canvas (`nodrag nowheel nokey`).
 */
export function NoteNodeView({ data, selected }: NodeProps<NoteNode>) {
  const [draft, setDraft] = useState<string | null>(null);
  /** Ends editing, keeping the text when `keep`. */
  const finish = (keep: boolean) => {
    if (keep && draft !== null) data.onText(draft);
    setDraft(null);
  };
  return (
    <div
      className={`h-full min-h-16 w-full min-w-40 rounded-md border bg-muted px-3 py-2 text-sm text-muted-foreground shadow-xs ${
        selected ? "border-primary ring-2 ring-ring/50" : "border-border"
      }`}
      onDoubleClick={() => setDraft(data.text)}
      onKeyDown={(e) => {
        if (draft === null && e.key === "Enter") {
          e.preventDefault();
          setDraft(data.text);
        }
      }}
    >
      {draft === null ? (
        <p className="whitespace-pre-wrap break-words">{data.text === "" ? <em>Double-click to write a note</em> : data.text}</p>
      ) : (
        <textarea
          aria-label="Note text"
          className="nodrag nowheel nokey h-full min-h-12 w-full resize-none bg-transparent text-foreground outline-none"
          // Editing starts on purpose (double-click / Enter), so taking focus is expected.
          autoFocus
          value={draft}
          onChange={(e) => setDraft(e.target.value)}
          onBlur={() => finish(true)}
          onKeyDown={(e) => {
            e.stopPropagation();
            if (e.key === "Escape") finish(false);
            else if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) finish(true);
          }}
        />
      )}
    </div>
  );
}
