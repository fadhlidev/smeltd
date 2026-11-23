"use client";

import { useMemo } from "react";

import type { FileContent } from "@/lib/smeltd/files";

import { CanvasEditor } from "./canvas-editor";
import { parseGraph } from "./yaml-model";

/** File name endings of definitions the canvas edits. */
const DEFINITION_SUFFIXES = [".pipeline.yaml", ".workflow.yaml"];

/** Whether `path` names a Pipeline or Workflow definition, by its name. */
export function isDefinitionPath(path: string): boolean {
  return DEFINITION_SUFFIXES.some((s) => path.endsWith(s) && path.length > s.length && !path.endsWith(`/${s}`));
}

/**
 * The canvas for definition `path` holding `file`, or why it can't be drawn
 * (not YAML, or neither kind). Re-reads the graph only when the text changes.
 */
export function DefinitionEditor({ path, file }: { path: string; file: FileContent }) {
  const parsed = useMemo(() => parseGraph(file.content), [file.content]);
  if ("error" in parsed) {
    return (
      <p role="alert" className="p-4 text-sm text-destructive">
        {parsed.error}
      </p>
    );
  }
  return <CanvasEditor path={path} file={file} graph={parsed.graph} />;
}
