/**
 * Pure helpers over an import preview: what the report says per file, which
 * secrets the converted files expect, and whether the import can be applied.
 */
import type { StepProblems } from "@/features/canvas";

import type { ImportedFile, ImportEntry, ImportPreview } from "./api";

/** File names the import accepts, as the file picker's `accept`. */
export const ACCEPTED = ".ktr,.kjb,.xml,.zip";

/** Count of report entries per level. */
export type LevelCounts = { error: number; warning: number; info: number };

/** How many report entries `entries` has of each level. */
export function countLevels(entries: readonly ImportEntry[]): LevelCounts {
  const out = { error: 0, warning: 0, info: 0 };
  for (const e of entries) out[e.level] += 1;
  return out;
}

/** Report entries ordered by weight: errors, then warnings, then the rest, each in report order. */
export function byWeight(entries: readonly ImportEntry[]): ImportEntry[] {
  const rank = { error: 0, warning: 1, info: 2 } as const;
  return [...entries].sort((a, b) => rank[a.level] - rank[b.level]);
}

/**
 * The report entries about `file`: those from its source that name one of
 * its steps, or that name no step at all (about the source as a whole).
 * A connection file only gets the entries naming no step.
 */
export function entriesFor(file: ImportedFile, report: readonly ImportEntry[]): ImportEntry[] {
  return report.filter((e) => e.source === file.source && (file.kind === "connection" ? !e.id : true));
}

/** Placeholder steps of `report` (unsupported in the source, kept so links survive), by source and step id. */
function placeholders(report: readonly ImportEntry[], source: string): ImportEntry[] {
  return report.filter((e) => e.source === source && e.code === "placeholder" && e.id);
}

/**
 * What the canvas badges on the steps of `file`: the engine's problems
 * (`issues`), plus a warning on every placeholder step saying what to
 * replace. Steps with nothing to say are absent.
 */
export function stepBadges(file: ImportedFile, report: readonly ImportEntry[]): ReadonlyMap<string, StepProblems> {
  const out = new Map<string, StepProblems>();
  /** The badge of step `id`, created empty on first use. */
  const at = (id: string) => {
    const found = out.get(id) ?? { errors: 0, warnings: 0, messages: [] };
    out.set(id, found);
    return found;
  };
  for (const d of file.issues) {
    const id = d.location?.step;
    if (!id) continue;
    const b = at(id);
    if (d.severity === "error") b.errors += 1;
    else b.warnings += 1;
    b.messages.push(d.detail ? `${d.summary}: ${d.detail}` : d.summary);
  }
  for (const e of placeholders(report, file.source)) {
    const b = at(e.id ?? "");
    b.warnings += 1;
    b.messages.push(e.message);
  }
  return out;
}

/** `${secret:NAME}` as the import writes it. */
const SECRET = /\$\{secret:([A-Za-z0-9_.-]+)\}/g;

/** The secret names the report asks to store, each once, in report order. */
export function secretNames(report: readonly ImportEntry[]): string[] {
  const out: string[] = [];
  for (const e of report) {
    if (e.code !== "secret_reference") continue;
    for (const m of e.message.matchAll(SECRET)) if (m[1] && !out.includes(m[1])) out.push(m[1]);
  }
  return out;
}

/** Paths in `preview` that already exist: applying replaces them only with overwrite on. */
export function existing(preview: ImportPreview): string[] {
  return preview.files.filter((f) => f.exists).map((f) => f.path);
}

/** The file to open once imported: the first definition, else the first file, else none. */
export function firstToOpen(paths: readonly { path: string }[], files: readonly ImportedFile[]): string | null {
  const definition = files.find((f) => f.kind !== "connection");
  return definition?.path ?? paths[0]?.path ?? null;
}

/** Short words for a file's kind, shown beside its path. */
export const KIND_LABEL: Record<ImportedFile["kind"], string> = {
  pipeline: "Pipeline",
  workflow: "Workflow",
  connection: "Connection",
};
