/**
 * The node and task catalog (`GET /nodes`, `GET /tasks`): what the palette
 * offers and what the canvas shows for each step type. It only changes with
 * the engine binary, so it is never refetched in a session.
 */
import { queryOptions } from "@tanstack/react-query";

import type { Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import type { GraphKind } from "./graph";

/** One step type as the catalog lists it. */
export type CatalogEntry = Schema<"CatalogEntry">;

/** One palette group: a category title and its types in catalog order. */
export type CatalogGroup = { label: string; entries: CatalogEntry[] };

/** Catalog path for the steps of `kind`: nodes for pipelines, tasks for workflows. */
function catalogPath(kind: GraphKind): "/nodes" | "/tasks" {
  return kind === "Pipeline" ? "/nodes" : "/tasks";
}

/** Query for the step types a `kind` definition can use. */
export function catalogQuery(kind: GraphKind) {
  const path = catalogPath(kind);
  return queryOptions({
    queryKey: smeltdKeys.catalog(path),
    queryFn: async ({ signal }) => (await http.get<CatalogEntry[]>(path, { signal })).data,
    staleTime: Infinity,
  });
}

/**
 * The entries whose type, title or summary contains `search` (any case),
 * grouped by category in first-seen order. A blank search keeps them all.
 */
export function groupCatalog(entries: readonly CatalogEntry[], search: string): CatalogGroup[] {
  const needle = search.trim().toLowerCase();
  const groups = new Map<string, CatalogEntry[]>();
  for (const e of entries) {
    const hay = `${e.type} ${e.category_label} ${e.summary}`.toLowerCase();
    if (needle && !hay.includes(needle)) continue;
    groups.set(e.category_label, [...(groups.get(e.category_label) ?? []), e]);
  }
  return [...groups].map(([label, list]) => ({ label, entries: list }));
}
