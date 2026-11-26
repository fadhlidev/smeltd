"use client";

import { ReactFlowProvider } from "@xyflow/react";
import { useMemo, useState } from "react";

import { Canvas } from "./canvas";
import { createCanvasStore } from "./canvas-store";
import type { Graph } from "./graph";
import type { StepProblems } from "./validation";
import { parseGraph } from "./yaml-model";

/** No problems: the default. */
const NO_PROBLEMS: ReadonlyMap<string, StepProblems> = new Map();

/**
 * Definition text `content` drawn as a graph to look at, not edit (an
 * import before it is written, say), with `problems` badged on their
 * steps. Text that is no definition says why instead.
 */
export function DefinitionPreview({
  content,
  label,
  problems = NO_PROBLEMS,
}: {
  content: string;
  /** Accessible name of the canvas. */
  label: string;
  problems?: ReadonlyMap<string, StepProblems>;
}) {
  const parsed = useMemo(() => parseGraph(content), [content]);
  if ("error" in parsed) {
    return (
      <p role="alert" className="p-4 text-sm text-destructive">
        {parsed.error}
      </p>
    );
  }
  return <PreviewCanvas key={content} graph={parsed.graph} label={label} problems={problems} />;
}

/** The read-only canvas over its own store; keyed by the text so another text starts fresh. */
function PreviewCanvas({ graph, label, problems }: { graph: Graph; label: string; problems: ReadonlyMap<string, StepProblems> }) {
  const [store] = useState(() => createCanvasStore(graph));
  return (
    <ReactFlowProvider>
      <Canvas store={store} label={label} problems={problems} readOnly />
    </ReactFlowProvider>
  );
}
