/**
 * What the config form of a step can suggest, worked out from the graph:
 * the links feeding the step (whose fields it receives), the part of the
 * pipeline that runs to sample them, and the shape of the answers the
 * suggestions come from. Pure functions; the panel fetches.
 */
import type { SQLNamespace } from "@codemirror/lang-sql";

import type { Schema } from "@/lib/smeltd/api";

import type { Graph, GraphLink } from "./graph";
import { isErrorLink } from "./link-style";

/** One source of fields for a step: an upstream node's output (a port, or its rejected records). */
export type FieldSource = { node: string; port: string | null; errors: boolean };

/** The sources of the records step `id` receives, one per distinct link into it, in file order. */
export function fieldSources(graph: Graph, id: string): FieldSource[] {
  if (graph.kind !== "Pipeline") return [];
  const seen = new Set<string>();
  const out: FieldSource[] = [];
  for (const link of graph.links.filter((l: GraphLink) => l.to === id)) {
    const source = { node: link.from, port: link.port, errors: isErrorLink(graph.kind, link) };
    const key = JSON.stringify(source);
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(source);
  }
  return out;
}

/**
 * `graph` cut down to what feeds step `id` (its ancestors, without it): all
 * that runs to sample the fields it receives. The step's own config is not
 * in it, so editing that config doesn't ask for a new sample.
 */
export function upstreamGraph(graph: Graph, id: string): Graph {
  const keep = new Set<string>();
  const todo = graph.links.filter((l) => l.to === id).map((l) => l.from);
  while (todo.length) {
    const next = todo.pop() as string;
    if (keep.has(next) || next === id) continue;
    keep.add(next);
    for (const l of graph.links) if (l.to === next) todo.push(l.from);
  }
  return {
    kind: graph.kind,
    steps: graph.steps.filter((s) => keep.has(s.id)),
    links: graph.links.filter((l) => keep.has(l.from) && keep.has(l.to)),
    layout: {},
    notes: [],
  };
}

/** The field names of several samples, each once, in first-seen order. */
export function fieldNames(answers: readonly (Schema<"FieldsAnswer"> | undefined)[]): string[] {
  return [...new Set(answers.flatMap((a) => a?.fields.map((f) => f.name) ?? []))];
}

/** A connection's tables as SQL completion wants them: schema, then table, then its column names. */
export function tableNamespace(list: Schema<"TableList"> | undefined): SQLNamespace {
  const out: Record<string, Record<string, string[]>> = {};
  for (const t of list?.tables ?? []) {
    out[t.schema] ??= {};
    out[t.schema][t.table] = t.columns.map((c) => c.name);
  }
  return out;
}

/** The connection a config names (`connection: name`), or `null` when none or an inline one. */
export function connectionName(config: Record<string, unknown>): string | null {
  return typeof config.connection === "string" && config.connection !== "" ? config.connection : null;
}

/** Whether a config schema has a query to complete (an `x-smeltd-widget: sql` key anywhere). */
export function wantsTables(schema: unknown): boolean {
  return JSON.stringify(schema ?? {}).includes('"x-smeltd-widget":"sql"');
}
