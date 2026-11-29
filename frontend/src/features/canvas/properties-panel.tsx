"use client";

/**
 * Properties panel of the canvas: the config form of the one selected step.
 * The form comes from the step type's schema (catalog `config_schema`);
 * each edit goes through the canvas store (`configure`), so it is undoable
 * and written into the file like any canvas edit. Its suggestions come from
 * the server: the fields the step receives (sampled from what feeds it), the
 * project's connections and storages, and the tables of the connection the step names.
 */
import { useQueries, useQuery } from "@tanstack/react-query";
import { useMemo } from "react";
import { useStore } from "zustand";

import { ConfigForm, type ConfigFormContext } from "@/components/forms";
import type { RJSFSchema } from "@rjsf/utils";
import type { Answer, Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { type CatalogEntry, catalogQuery } from "./catalog";
import type { CanvasStore } from "./canvas-store";
import { configOf, type Graph, type Step } from "./graph";
import { connectionName, type FieldSource, fieldNames, fieldSources, tableNamespace, upstreamGraph, wantsTables } from "./step-context";
import { writeGraph } from "./yaml-model";

/** How long a sample of fields stays fresh: sampling runs part of the pipeline, so not on every render. */
const SAMPLE_STALE_MS = 60_000;

/** Query for the project's connection names. */
function connectionsQuery() {
  return {
    queryKey: smeltdKeys.connections(),
    queryFn: async ({ signal }: { signal: AbortSignal }) =>
      (await http.get<Answer<"/connections", "get">>("/connections", { signal })).data,
    staleTime: SAMPLE_STALE_MS,
  };
}

/** Query for the project's storage names. */
function storagesQuery() {
  return {
    queryKey: smeltdKeys.storages(),
    queryFn: async ({ signal }: { signal: AbortSignal }) =>
      (await http.get<Answer<"/storages", "get">>("/storages", { signal })).data,
    staleTime: SAMPLE_STALE_MS,
  };
}

/** Query for the tables (and columns) of connection `name`. */
function tablesQuery(name: string | null) {
  return {
    queryKey: smeltdKeys.tables(name ?? ""),
    queryFn: async ({ signal }: { signal: AbortSignal }) =>
      (await http.post<Schema<"TableList">>(`/connections/${encodeURIComponent(name ?? "")}/tables`, null, { signal })).data,
    enabled: name !== null,
    staleTime: SAMPLE_STALE_MS,
    retry: false,
  };
}

/** Query for the fields `source` sends, sampled by running `definition` (the part of the pipeline that feeds it). */
function fieldsQuery(definition: string, source: FieldSource) {
  return {
    queryKey: smeltdKeys.fields(definition, source.node, source.port, source.errors),
    queryFn: async ({ signal }: { signal: AbortSignal }) => {
      const body: Schema<"FieldsBody"> = { definition, node: source.node, port: source.port, errors: source.errors };
      return (await http.post<Schema<"FieldsAnswer">>("/fields", body, { signal })).data;
    },
    staleTime: SAMPLE_STALE_MS,
    retry: false,
  };
}

/** The answers of the field samples (stable function, so the result is only rebuilt when they change). */
function sampleData(samples: readonly { data?: Schema<"FieldsAnswer"> }[]) {
  return samples.map((s) => s.data);
}

/**
 * The suggestions for `step`'s form: fields from every link into it, the
 * project's connections, and the tables of its connection when its type has
 * a query. `source` is the file text, so the sample runs the file's params
 * and settings with the canvas's (unsaved) upstream steps.
 */
function useStepContext(graph: Graph, step: Step, entry: CatalogEntry | undefined, source: string): ConfigFormContext {
  const sources = useMemo(() => fieldSources(graph, step.id), [graph, step.id]);
  const upstream = useMemo(() => writeGraph(source, upstreamGraph(graph, step.id)), [source, graph, step.id]);
  const fields = useQueries({
    queries: sources.map((s) => fieldsQuery(upstream, s)),
    combine: sampleData,
  });
  const connections = useQuery(connectionsQuery());
  const storages = useQuery(storagesQuery());
  const config = configOf(graph.kind, step);
  const tables = useQuery(tablesQuery(wantsTables(entry?.config_schema) ? connectionName(config) : null));
  const fieldList = useMemo(() => fieldNames(fields), [fields]);
  const names = useMemo(() => connections.data?.connections.map((c) => c.name) ?? [], [connections.data]);
  const storageNames = useMemo(() => storages.data?.storages ?? [], [storages.data]);
  const namespace = useMemo(() => tableNamespace(tables.data), [tables.data]);
  return useMemo(
    () => ({ fields: fieldList, connections: names, storages: storageNames, tables: namespace }),
    [fieldList, names, storageNames, namespace],
  );
}

/** The panel: nothing selected, several selected, or the one step's config form. */
export function PropertiesPanel({ store }: { store: CanvasStore }) {
  const graph = useStore(store, (s) => s.graph);
  const source = useStore(store, (s) => s.source);
  const selected = useStore(store, (s) => s.selectedSteps);
  const step = selected.length === 1 ? graph.steps.find((s) => s.id === selected[0]) : undefined;
  return (
    <aside aria-label="Properties" className="nokey flex w-80 flex-none flex-col overflow-y-auto border-l">
      {step ? (
        <StepProperties key={step.id} store={store} graph={graph} step={step} source={source} />
      ) : (
        <p className="p-3 text-sm text-muted-foreground">
          {selected.length > 1 ? `${selected.length} steps selected.` : "Select a step to edit its settings."}
        </p>
      )}
    </aside>
  );
}

/** The header and config form of one step. */
function StepProperties({ store, graph, step, source }: { store: CanvasStore; graph: Graph; step: Step; source: string }) {
  const { data: catalog, isPending, isError } = useQuery(catalogQuery(graph.kind));
  const entry = catalog?.find((e) => e.type === step.type);
  const context = useStepContext(graph, step, entry, source);
  const value = useMemo(() => configOf(graph.kind, step), [graph.kind, step]);
  return (
    <div className="flex flex-col gap-3 p-3">
      <header className="flex flex-col gap-0.5">
        <h2 className="truncate text-sm font-semibold">{step.id}</h2>
        <p className="text-xs text-muted-foreground">{step.type}{entry ? ` · ${entry.summary}` : ""}</p>
      </header>
      {isPending ? (
        <p className="text-sm text-muted-foreground">Loading…</p>
      ) : !entry ? (
        <p className="text-sm text-destructive">
          {isError ? "Couldn't load the step types." : `Unknown type "${step.type}": edit it in the file.`}
        </p>
      ) : (
        <ConfigForm
          schema={entry.config_schema as RJSFSchema}
          value={value}
          context={context}
          idPrefix={`config-${step.id}`}
          onChange={(next) => store.getState().configure(step.id, next)}
        />
      )}
    </div>
  );
}
