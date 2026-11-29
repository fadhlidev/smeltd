/**
 * Maps the editor hints a config schema carries to form widgets. The engine
 * marks a config key needing more than a plain input with
 * `x-smeltd-widget` (see `GET /nodes` `config_schema`), so the form never
 * guesses from property names. This turns those marks into the form's UI
 * schema: `ui:widget` for text and list keys, `ui:field` for a connection
 * or storage (which replaces the whole "name or inline file" choice).
 */
import type { RJSFSchema, UiSchema } from "@rjsf/utils";

/** The editor hints the engine puts on config keys. */
export const WIDGET_HINTS = ["field", "fields", "sql", "expression", "connection", "storage"] as const;

/** One editor hint: which special editor a config key wants. */
export type WidgetHint = (typeof WIDGET_HINTS)[number];

/** The schema keyword holding the hint. */
export const HINT_KEY = "x-smeltd-widget";

/** Prefix of the local schema references the engine writes (`#/$defs/Name`). */
const DEFS_PREFIX = "#/$defs/";

/** `value` as a schema object, or `undefined` for anything else (a boolean schema, a list). */
function asSchema(value: unknown): RJSFSchema | undefined {
  return typeof value === "object" && value !== null && !Array.isArray(value) ? (value as RJSFSchema) : undefined;
}

/** The hint written on `schema` itself, if it is a known one. */
function ownHint(schema: RJSFSchema): WidgetHint | undefined {
  const hint = schema[HINT_KEY];
  return WIDGET_HINTS.includes(hint as WidgetHint) ? (hint as WidgetHint) : undefined;
}

/** The definition `ref` (`#/$defs/Name`) points to in `root`, if any. */
function definition(root: RJSFSchema, ref: unknown): RJSFSchema | undefined {
  if (typeof ref !== "string" || !ref.startsWith(DEFS_PREFIX)) return undefined;
  const defs = asSchema(root.$defs);
  return defs ? asSchema(defs[ref.slice(DEFS_PREFIX.length)]) : undefined;
}

/**
 * The hint of a config key: on its schema, on the definition it references,
 * or on the one non-null choice of an optional key (`anyOf: [X, null]`).
 */
export function hintOf(schema: RJSFSchema, root: RJSFSchema): WidgetHint | undefined {
  const own = ownHint(schema);
  if (own) return own;
  const target = definition(root, schema.$ref);
  if (target) return ownHint(target);
  const choices = (schema.anyOf ?? schema.oneOf ?? []).map(asSchema).filter((c) => c !== undefined);
  const real = choices.filter((c) => c.type !== "null");
  return choices.length === 2 && real.length === 1 ? hintOf(real[0], root) : undefined;
}

/** The UI schema entry that shows a key with `hint`. */
function uiFor(hint: WidgetHint): UiSchema {
  return hint === "connection" || hint === "storage"
    ? { "ui:field": hint, "ui:fieldReplacesAnyOrOneOf": true }
    : { "ui:widget": hint };
}

/**
 * The UI schema of an object schema's keys: hinted keys get their editor,
 * inline objects and list items are walked too. Referenced definitions are
 * not walked here: {@link uiSchemaFor} gives each one its own entry.
 */
function objectUi(schema: RJSFSchema, root: RJSFSchema): UiSchema {
  const ui: UiSchema = {};
  for (const [key, value] of Object.entries(schema.properties ?? {})) {
    const prop = asSchema(value);
    if (!prop) continue;
    const hint = hintOf(prop, root);
    const inner = nestedUi(prop, root);
    if (hint) ui[key] = uiFor(hint);
    else if (inner) ui[key] = inner;
  }
  return ui;
}

/** The UI schema inside a key without a hint: its inline object keys or list items, if any need one. */
function nestedUi(schema: RJSFSchema, root: RJSFSchema): UiSchema | undefined {
  if (schema.properties) {
    const ui = objectUi(schema, root);
    return Object.keys(ui).length ? ui : undefined;
  }
  const items = asSchema(schema.items);
  if (!items || items.$ref) return undefined;
  const hint = hintOf(items, root);
  const inner = hint ? uiFor(hint) : nestedUi(items, root);
  return inner ? { items: inner } : undefined;
}

/**
 * The UI schema for a config schema: its own keys plus, under
 * `ui:definitions`, one entry per definition (`#/$defs/Name`), which the
 * form applies wherever that definition is used (list items, nested keys).
 * Without any hint it is `{}`: every key gets the default input.
 */
export function uiSchemaFor(root: RJSFSchema): UiSchema {
  const ui = objectUi(root, root);
  const defs: Record<string, UiSchema> = {};
  for (const [name, value] of Object.entries(asSchema(root.$defs) ?? {})) {
    const def = asSchema(value);
    if (!def) continue;
    const hint = ownHint(def);
    const inner = hint ? uiFor(hint) : nestedUi(def, root);
    if (inner) defs[`${DEFS_PREFIX}${name}`] = inner;
  }
  if (Object.keys(defs).length) ui["ui:definitions"] = defs;
  return ui;
}
