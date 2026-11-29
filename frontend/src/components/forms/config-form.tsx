"use client";

/**
 * A config form generated from a JSON Schema (a step type's `config_schema`
 * from `GET /nodes` or `GET /tasks`). Built on rjsf with its shadcn theme;
 * keys the engine marks with `x-smeltd-widget` get the special editors
 * (code editor, field and connection pickers). Errors show while typing,
 * and there is no submit button: every valid or invalid edit goes to
 * `onChange`, since the file (not the form) holds the value.
 */
import { withTheme } from "@rjsf/core";
import { generateTheme } from "@rjsf/shadcn";
import type { RegistryFieldsType, RegistryWidgetsType, RJSFSchema, UiSchema } from "@rjsf/utils";
import { useMemo } from "react";

import { ExpressionWidget, SqlWidget } from "./code-widget";
import { type ConfigFormContext, EMPTY_CONTEXT } from "./form-context";
import { ConfigObjectTemplate } from "./object-template";
import { ConnectionField, FieldsWidget, FieldWidget, StorageField } from "./pickers";
import { uiSchemaFor } from "./schema-ui";
import { configValidator } from "./validator";

/** The shadcn-themed rjsf form. */
const ThemedForm = withTheme(generateTheme());

/** Widgets for the editor hints that edit one key's value. */
const WIDGETS: RegistryWidgetsType = { field: FieldWidget, fields: FieldsWidget, sql: SqlWidget, expression: ExpressionWidget };

/** Fields for the editor hints that replace a whole key (its choice of shapes too). */
const FIELDS: RegistryFieldsType = { connection: ConnectionField, storage: StorageField };

/** Layout templates: required keys first, the rest under "Advanced". */
const TEMPLATES = { ObjectFieldTemplate: ConfigObjectTemplate };

/**
 * How defaults enter the form: never. A default the engine applies anyway
 * shouldn't be written into the file just because the form was opened.
 */
const DEFAULTS = { emptyObjectFields: "skipDefaults", arrayMinItems: { populate: "never" } } as const;

/** A config value: the keys of one step's config. */
export type ConfigValue = Record<string, unknown>;

/** Props of {@link ConfigForm}. */
export type ConfigFormProps = {
  /** The step type's config schema; `{}` when the type takes no config. */
  schema: RJSFSchema;
  /** The current config, as the file holds it. */
  value: ConfigValue;
  /** Gets every edit, as the whole new config. */
  onChange: (value: ConfigValue) => void;
  /** Names the special editors suggest. */
  context?: ConfigFormContext;
  /** Prefix of the input ids, so two forms on one page don't clash. */
  idPrefix?: string;
};

/**
 * The schema as the form shows it: without the root title and description,
 * which name the engine's own config type and mean nothing to a user (the
 * panel around the form already says which step it is).
 */
export function formSchema(schema: RJSFSchema): RJSFSchema {
  const rest = { ...schema };
  delete rest.title;
  delete rest.description;
  return { type: "object", ...rest };
}

/** The UI schema of `schema`: its editor hints, and no submit button. */
export function formUiSchema(schema: RJSFSchema): UiSchema {
  return { ...uiSchemaFor(schema), "ui:submitButtonOptions": { norender: true } };
}

/** Whether `schema` has any key to edit. */
export function hasKeys(schema: RJSFSchema): boolean {
  return Object.keys(schema.properties ?? {}).length > 0;
}

/** The generated config form. A schema without keys shows a short note instead of an empty form. */
export function ConfigForm({ schema, value, onChange, context = EMPTY_CONTEXT, idPrefix = "config" }: ConfigFormProps) {
  const shown = useMemo(() => formSchema(schema), [schema]);
  const ui = useMemo(() => formUiSchema(schema), [schema]);
  if (!hasKeys(schema)) return <p className="text-sm text-muted-foreground">This type has no settings.</p>;
  return (
    <ThemedForm
      schema={shown}
      uiSchema={ui}
      formData={value}
      validator={configValidator}
      widgets={WIDGETS}
      fields={FIELDS}
      templates={TEMPLATES}
      formContext={context}
      idPrefix={idPrefix}
      liveValidate="onChange"
      showErrorList={false}
      noHtml5Validate
      experimental_defaultFormStateBehavior={DEFAULTS}
      onChange={(e) => onChange((e.formData ?? {}) as ConfigValue)}
    />
  );
}
