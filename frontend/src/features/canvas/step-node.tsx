"use client";

import { Handle, type NodeProps, Position } from "@xyflow/react";
import { Box } from "lucide-react";
import { DynamicIcon, type IconName, iconNames } from "lucide-react/dynamic";

import type { StepNode } from "./flow";

/** Names lucide knows; catalog icons outside it fall back to a plain box. */
const ICONS = new Set<string>(iconNames);

/** The catalog icon `name` when lucide has it, else a box. */
function StepIcon({ name }: { name: string | undefined }) {
  if (!name || !ICONS.has(name)) return <Box aria-hidden className="size-4" />;
  return <DynamicIcon name={name as IconName} aria-hidden className="size-4" fallback={() => <Box className="size-4" />} />;
}

/** Vertical place of handle `i` of `n` along a side, in percent. */
function spread(i: number, n: number): string {
  return `${((i + 1) * 100) / (n + 1)}%`;
}

/**
 * One step on the canvas: icon, id and type, with its connection points.
 * Inputs sit on the left (main first, then named info inputs), outputs on
 * the right (one main output, or one per named port).
 */
export function StepNodeView({ id, data, selected }: NodeProps<StepNode>) {
  const targets: (string | null)[] = [null, ...data.inputs];
  const sources: (string | null)[] = data.ports.length > 0 ? data.ports : [null];
  return (
    <div
      className={`flex min-w-36 items-center gap-2 rounded-md border bg-card px-3 py-2 text-card-foreground shadow-xs ${
        selected ? "border-primary ring-2 ring-ring/50" : "border-border"
      }`}
      title={data.info?.summary ?? `Unknown type "${data.type}"`}
    >
      <span className={data.info ? "text-muted-foreground" : "text-destructive"}>
        <StepIcon name={data.info?.icon} />
      </span>
      <span className="flex min-w-0 flex-col">
        <span className="truncate text-sm font-medium">{id}</span>
        <span className="truncate text-xs text-muted-foreground">{data.info?.category_label ?? data.type}</span>
      </span>
      {targets.map((name, i) => (
        <Handle
          key={`in:${name ?? ""}`}
          id={name}
          type="target"
          position={Position.Left}
          style={{ top: spread(i, targets.length) }}
          title={name ?? "input"}
          aria-label={`${id} ${name ?? "input"}`}
        />
      ))}
      {sources.map((name, i) => (
        <Handle
          key={`out:${name ?? ""}`}
          id={name}
          type="source"
          position={Position.Right}
          style={{ top: spread(i, sources.length) }}
          title={name ?? "output"}
          aria-label={`${id} ${name ?? "output"}`}
        />
      ))}
    </div>
  );
}
