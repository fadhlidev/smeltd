"use client";

/**
 * Pickers of config forms: one field (`x-smeltd-widget: field`), a list of
 * fields (`fields`), a connection (`connection`) and a storage (`storage`). Each suggests the names
 * the form context knows but takes any text, since the suggestions can be
 * missing (no sample of upstream records yet, a connection not created yet).
 */
import type { FieldProps, WidgetProps } from "@rjsf/utils";
import { X } from "lucide-react";
import { type KeyboardEvent, useId, useState } from "react";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";

import { contextOf } from "./form-context";

/** Props of {@link SuggestInput}. */
type SuggestInputProps = Omit<React.ComponentProps<typeof Input>, "list"> & {
  /** Names offered as the user types. */
  suggestions: readonly string[];
};

/** A text input offering `suggestions` (the platform's own list, keyboard reachable). */
function SuggestInput({ suggestions, ...props }: SuggestInputProps) {
  const list = useId();
  return (
    <>
      <Input {...props} list={list} autoComplete="off" />
      <datalist id={list}>
        {suggestions.map((s) => (
          <option key={s} value={s} />
        ))}
      </datalist>
    </>
  );
}

/** The text an input leaves: an emptied optional key is left out (`undefined`), a required one stays `""`. */
export function inputValue(text: string, required: boolean | undefined): string | undefined {
  return text === "" && !required ? undefined : text;
}

/** Widget for `x-smeltd-widget: field`: one field name, suggested from the fields the step receives. */
export function FieldWidget({ id, value, required, disabled, readonly, placeholder, label, rawErrors, onChange, onBlur, onFocus, registry }: WidgetProps) {
  return (
    <SuggestInput
      id={id}
      aria-label={label}
      aria-invalid={Boolean(rawErrors?.length)}
      value={typeof value === "string" ? value : ""}
      suggestions={contextOf(registry.formContext).fields}
      disabled={disabled || readonly}
      placeholder={placeholder || "field"}
      onChange={(e) => onChange(inputValue(e.target.value, required))}
      onBlur={(e) => onBlur(id, e.target.value)}
      onFocus={(e) => onFocus(id, e.target.value)}
    />
  );
}

/** `names` with `name` added at the end; a blank name changes nothing. Repeats are allowed (some keys want them). */
export function addName(names: readonly string[], name: string): string[] {
  const trimmed = name.trim();
  return trimmed ? [...names, trimmed] : [...names];
}

/** Widget for `x-smeltd-widget: fields`: a list of field names, added with Enter and removed one by one. */
export function FieldsWidget({ id, value, disabled, readonly, label, rawErrors, onChange, onBlur, onFocus, registry }: WidgetProps) {
  const names: string[] = Array.isArray(value) ? value.filter((v): v is string => typeof v === "string") : [];
  const [draft, setDraft] = useState("");
  const locked = disabled || readonly;
  /** Adds the typed name on Enter (instead of submitting anything). */
  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key !== "Enter") return;
    e.preventDefault();
    if (!draft.trim()) return;
    onChange(addName(names, draft));
    setDraft("");
  };
  return (
    <div className="flex flex-col gap-1.5">
      {names.length > 0 && (
        <ul aria-label={`${label} list`} className="flex flex-wrap gap-1">
          {names.map((name, i) => (
            <li key={`${name}-${i}`}>
              <Badge variant="secondary" className="gap-0.5 pr-0.5">
                {name}
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label={`Remove ${name}`}
                  disabled={locked}
                  onClick={() => onChange(names.filter((_, j) => j !== i))}
                >
                  <X />
                </Button>
              </Badge>
            </li>
          ))}
        </ul>
      )}
      <SuggestInput
        id={id}
        aria-label={label}
        aria-invalid={Boolean(rawErrors?.length)}
        value={draft}
        suggestions={contextOf(registry.formContext).fields}
        disabled={locked}
        placeholder="Add a field, then Enter"
        onChange={(e) => setDraft(e.target.value)}
        onKeyDown={onKeyDown}
        onBlur={() => onBlur(id, names)}
        onFocus={() => onFocus(id, names)}
      />
    </div>
  );
}

/** What a {@link NamedFileField} names: a connection or a storage file. */
type NamedFile = "connection" | "storage";

/**
 * Field naming a project file of kind `what` (`connections/` or
 * `storages/`), suggested from the project's names. It replaces the
 * schema's choice between a name and an inline value; an inline one
 * (written in the file by hand) is kept as is and only described, since
 * it may hold login keys that belong in a file of their own.
 */
function NamedFileField({ what, fieldPathId, formData, required, disabled, readonly, name, schema, rawErrors, onChange, registry }: FieldProps & { what: NamedFile }) {
  const id = fieldPathId.$id;
  const context = contextOf(registry.formContext);
  const label = schema.title ?? name;
  const inline = typeof formData === "object" && formData !== null;
  return (
    <div className="flex flex-col gap-2">
      <label htmlFor={id} className="text-sm font-medium">
        {label}
        {required ? "*" : null}
      </label>
      {inline ? (
        <p id={id} className="text-sm text-muted-foreground">
          Inline {what}, written in the file. Edit it there, or replace it with a {what} file.
        </p>
      ) : (
        <SuggestInput
          id={id}
          aria-invalid={Boolean(rawErrors?.length)}
          value={typeof formData === "string" ? formData : ""}
          suggestions={what === "connection" ? context.connections : context.storages}
          disabled={disabled || readonly}
          placeholder={`${what} name`}
          onChange={(e) => onChange(inputValue(e.target.value, required), fieldPathId.path)}
        />
      )}
      {rawErrors?.map((e) => (
        <p key={e} className="text-sm text-destructive">
          {e}
        </p>
      ))}
    </div>
  );
}

/** Field for `x-smeltd-widget: connection`: a connection file's name (see {@link NamedFileField}). */
export function ConnectionField(props: FieldProps) {
  return <NamedFileField {...props} what="connection" />;
}

/** Field for `x-smeltd-widget: storage`: a storage file's name, the login of remote files (see {@link NamedFileField}). */
export function StorageField(props: FieldProps) {
  return <NamedFileField {...props} what="storage" />;
}
