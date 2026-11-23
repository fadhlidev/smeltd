/**
 * How a link looks: what it carries (main records, rejected records, the
 * true or false side of a test, a task's success or failure), how its source
 * shares records when several links leave one output (copy or distribute),
 * and how many copies of a step run. Pure, so the drawing only maps these
 * to classes and labels.
 */
import type { GraphKind, GraphLink, Step } from "./graph";

/**
 * Handle id of the output every step has for failures: pipeline error links
 * (`kind: error`) and workflow edges taken when a task fails
 * (`when: on_failure`). Namespaced so it never clashes with a port name.
 */
export const ERROR_HANDLE = "smeltd:error";

/**
 * What a link carries, which picks its colour and dash: `main` records,
 * `error` (rejected records, or a failed task), `yes` (a `true` port or a
 * succeeded task) and `no` (a `false` port).
 */
export type LinkStyle = "main" | "error" | "yes" | "no";

/** How a node hands records to several links leaving one output. */
export type Movement = "copy" | "distribute";

/** `rest[key]` when it is a string, else `undefined`. */
function restText(link: GraphLink, key: string): string | undefined {
  const v = link.rest[key];
  return typeof v === "string" ? v : undefined;
}

/** Whether `link` leaves through the failure output (see {@link ERROR_HANDLE}). */
export function isErrorLink(kind: GraphKind, link: GraphLink): boolean {
  return kind === "Pipeline"
    ? restText(link, "kind") === "error"
    : restText(link, "when") === "on_failure";
}

/** What `link` carries in a graph of `kind`. */
export function linkStyle(kind: GraphKind, link: GraphLink): LinkStyle {
  if (isErrorLink(kind, link)) return "error";
  if (kind === "Workflow") return restText(link, "when") === "on_success" ? "yes" : "main";
  if (link.port === "true") return "yes";
  if (link.port === "false") return "no";
  return "main";
}

/** The rest of a link drawn from the failure output: `kind: error`, or `when: on_failure` in a workflow. */
export function errorRest(kind: GraphKind): Record<string, unknown> {
  return kind === "Pipeline" ? { kind: "error" } : { when: "on_failure" };
}

/** The `movement:` of `step`; anything but `distribute` is the default, copy. */
export function movementOf(step: Step | undefined): Movement {
  return step?.entry.movement === "distribute" ? "distribute" : "copy";
}

/** The `copies:` of `step` when it is a whole number above 1, else 1 (the engine's default). */
export function copiesOf(step: Step): number {
  const n = step.entry.copies;
  return typeof n === "number" && Number.isInteger(n) && n > 1 ? n : 1;
}

/**
 * How many main links leave the same output as `link` (same source and
 * port). Error links don't count: rejected records aren't shared out.
 */
export function fanOut(kind: GraphKind, links: readonly GraphLink[], link: GraphLink): number {
  if (isErrorLink(kind, link)) return 1;
  return links.filter((l) => l.from === link.from && l.port === link.port && !isErrorLink(kind, l)).length;
}

/**
 * The words on a link: a mark and name for what it carries (`✕ error`,
 * `✓ true`, `on success`, the port), then `copy`/`distribute` when its
 * output feeds several links. Empty for a lone main link.
 */
export function linkLabel(style: LinkStyle, kind: GraphKind, link: GraphLink, shared: Movement | null): string {
  const names: Record<LinkStyle, string | null> = {
    error: kind === "Pipeline" ? "✕ error" : "✕ on failure",
    yes: kind === "Pipeline" ? "✓ true" : "✓ on success",
    no: "○ false",
    main: link.port,
  };
  return [names[style], shared].filter((p) => p !== null).join(" · ");
}
