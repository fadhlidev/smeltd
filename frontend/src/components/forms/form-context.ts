/**
 * What the special editors of a config form offer: the names they suggest,
 * given by whoever shows the form (the canvas knows the step's upstream
 * fields and the project's connections and storages; the form itself fetches nothing).
 */
import type { SQLNamespace } from "@codemirror/lang-sql";

/** Suggestions for the special editors of one config form. */
export type ConfigFormContext = {
  /** Fields the step receives, for field pickers and expression completion. */
  fields: readonly string[];
  /** Connection names of the project, for the connection picker. */
  connections: readonly string[];
  /** Storage names of the project, for the storage picker. */
  storages: readonly string[];
  /** Tables and columns of the step's connection, for SQL completion; empty when unknown. */
  tables: SQLNamespace;
};

/** A context with nothing to suggest: every editor still works, as free text. */
export const EMPTY_CONTEXT: ConfigFormContext = { fields: [], connections: [], storages: [], tables: {} };

/** The context a widget got from its form, or {@link EMPTY_CONTEXT} when none was given. */
export function contextOf(formContext: unknown): ConfigFormContext {
  const given = (formContext ?? {}) as Partial<ConfigFormContext>;
  return {
    fields: given.fields ?? EMPTY_CONTEXT.fields,
    connections: given.connections ?? EMPTY_CONTEXT.connections,
    storages: given.storages ?? EMPTY_CONTEXT.storages,
    tables: given.tables ?? EMPTY_CONTEXT.tables,
  };
}
