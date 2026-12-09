"use client";

import { Handle, type NodeProps, Position } from "@xyflow/react";
import { Box, CircleAlert, CirclePause, TriangleAlert } from "lucide-react";
import { DynamicIcon, type IconName, iconNames } from "lucide-react/dynamic";

import { Badge } from "@/components/ui/badge";
import { ContextMenu, ContextMenuContent, ContextMenuItem, ContextMenuSeparator, ContextMenuTrigger } from "@/components/ui/context-menu";
import type { StepMetrics } from "@/features/runs";

import type { StepNode } from "./flow";
import type { StepProblems } from "./validation";
import { ERROR_HANDLE } from "./link-style";
import { type StepActions, useStepActions } from "./step-actions";

/** Names lucide knows; catalog icons outside it fall back to a plain box. */
const ICONS = new Set<string>(iconNames);

/** The catalog icon `name` when lucide has it, else a box. */
export function StepIcon({ name, className = "size-4 shrink-0" }: { name: string | undefined; className?: string }) {
  if (!name || !ICONS.has(name)) return <Box aria-hidden className={className} />;
  return <DynamicIcon name={name as IconName} aria-hidden className={className} fallback={() => <Box className={className} />} />;
}

/** Vertical place of handle `i` of `n` along a side, in percent. */
function spread(i: number, n: number): string {
  return `${((i + 1) * 100) / (n + 1)}%`;
}

/**
 * One step on the canvas: icon, id and type, with its connection points.
 * Inputs sit on the left (main first, then named info inputs), outputs on
 * the right (one main output, or one per named port), and the failure
 * output (rejected records, or a failed task) at the bottom. More than one
 * copy shows an `xN` badge, and the engine's problems with the step as a
 * badge with their count (errors red, warnings only muted). After a run,
 * its counters sit under the step, and a breakpoint shows as a mark on
 * its bottom-left. Right-click offers the editor's step actions (see
 * {@link StepMenu}).
 */
export function StepNodeView(props: NodeProps<StepNode>) {
  const actions = useStepActions();
  const box = <StepBox id={props.id} data={props.data} selected={props.selected} />;
  if (!actions.preview && !actions.breakpoint) return box;
  return (
    <ContextMenu>
      <ContextMenuTrigger asChild>{box}</ContextMenuTrigger>
      <StepMenu id={props.id} actions={actions} hasBreakpoint={props.data.breakpoint !== null} />
    </ContextMenu>
  );
}

/** Props of {@link StepMenu}. */
type StepMenuProps = { id: string; actions: StepActions; hasBreakpoint: boolean };

/** The context menu of step `id`: preview what it sends or rejects, set or edit its breakpoint. */
function StepMenu({ id, actions: { preview, breakpoint }, hasBreakpoint }: StepMenuProps) {
  return (
    <ContextMenuContent aria-label={`Actions of ${id}`}>
      {preview && <ContextMenuItem onSelect={() => preview(id, false)}>Preview records</ContextMenuItem>}
      {preview && <ContextMenuItem onSelect={() => preview(id, true)}>Preview rejected records</ContextMenuItem>}
      {preview && breakpoint && <ContextMenuSeparator />}
      {breakpoint && (
        <ContextMenuItem onSelect={() => breakpoint(id)}>{hasBreakpoint ? "Edit breakpoint…" : "Add breakpoint…"}</ContextMenuItem>
      )}
    </ContextMenuContent>
  );
}

/** Props of {@link StepBox}: the step, plus what a menu trigger hands its child. */
type StepBoxProps = Pick<NodeProps<StepNode>, "id" | "data" | "selected"> & React.ComponentProps<"div">;

/** The step itself; passes a menu trigger's props (handlers, ref, state) to its box. */
function StepBox({ id, data, selected, ...trigger }: StepBoxProps) {
  const targets: (string | null)[] = [null, ...data.inputs];
  const sources: (string | null)[] = data.ports.length > 0 ? data.ports : [null];
  return (
    <div
      {...trigger}
      className={`relative flex min-w-36 items-center gap-2 rounded-md border bg-card px-3 py-2 text-card-foreground shadow-xs ${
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
      {data.copies > 1 && (
        <Badge
          variant="secondary"
          className="absolute -top-2 -right-2 h-4 px-1.5 font-mono text-[10px]"
          title={`${data.copies} copies run side by side`}
        >
          x{data.copies}
        </Badge>
      )}
      {data.problems && <ProblemBadge problems={data.problems} />}
      {data.metrics && <MetricsStrip metrics={data.metrics} />}
      {data.breakpoint && <BreakpointMark id={id} condition={data.breakpoint} />}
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
      <Handle
        id={ERROR_HANDLE}
        type="source"
        position={Position.Bottom}
        className="smeltd-handle-error"
        title={data.failure}
        aria-label={`${id} ${data.failure}`}
      />
    </div>
  );
}

/**
 * The count of the engine's problems with a step, top-left of it: errors
 * in the destructive colour, warnings only in the muted one. Hovering shows
 * every message; screen readers get the count and the messages as the label.
 */
function ProblemBadge({ problems }: { problems: StepProblems }) {
  const errors = problems.errors > 0;
  const count = errors ? problems.errors : problems.warnings;
  const what = errors ? `${count} error${count === 1 ? "" : "s"}` : `${count} warning${count === 1 ? "" : "s"}`;
  const text = problems.messages.join("\n");
  return (
    <Badge
      variant={errors ? "destructive" : "outline"}
      className="absolute -top-2 -left-2 h-4 gap-0.5 bg-card px-1 text-[10px]"
      role="status"
      aria-label={`${what}: ${text}`}
      title={text}
    >
      {errors ? <CircleAlert aria-hidden /> : <TriangleAlert aria-hidden />}
      {count}
    </Badge>
  );
}

/** The mark of a step's breakpoint, bottom-left of it; the condition is its tooltip and label. */
function BreakpointMark({ id, condition }: { id: string; condition: string }) {
  const label = `Breakpoint on ${id}: ${condition}`;
  return (
    <span role="img" aria-label={label} title={label} className="absolute -bottom-2 -left-2 rounded-full bg-card text-destructive">
      <CirclePause aria-hidden className="size-4" />
    </span>
  );
}

/** Counts like `1.2K`, `3.4M`, short enough for under a step. */
const COMPACT = new Intl.NumberFormat("en", { notation: "compact", maximumFractionDigits: 1 });

/** Words for how a step ended (or that it runs), for the strip's label. */
const STATUS_WORDS: Record<StepMetrics["status"], string> = {
  running: "running",
  succeeded: "succeeded",
  failed: "failed",
  cancelled: "stopped",
  skipped: "skipped",
};

/**
 * A step's counters in the last run, under it: records in, out, rejected
 * (in the destructive colour when any) and the rate while it runs. The
 * label reads them out in full with the step's status.
 */
export function MetricsStrip({ metrics }: { metrics: StepMetrics }) {
  const { status, records_in, records_out, records_error, records_per_sec } = metrics;
  const label =
    `${STATUS_WORDS[status]}: ${records_in} in, ${records_out} out, ${records_error} rejected` +
    (status === "running" ? `, ${records_per_sec} records/s` : "");
  const tone = status === "failed" ? "border-destructive text-destructive" : "border-border text-muted-foreground";
  return (
    <div
      role="status"
      aria-label={label}
      title={label}
      className={`absolute top-full left-1/2 mt-1 flex -translate-x-1/2 items-center gap-1.5 rounded border bg-card px-1.5 font-mono text-[10px] whitespace-nowrap ${tone}`}
    >
      <span>in {COMPACT.format(records_in)}</span>
      <span>out {COMPACT.format(records_out)}</span>
      {records_error > 0 && <span className="text-destructive">err {COMPACT.format(records_error)}</span>}
      {status === "running" && <span>{COMPACT.format(records_per_sec)}/s</span>}
    </div>
  );
}
