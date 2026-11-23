"use client";

/**
 * Code editor widget of config forms, for SQL (`x-smeltd-widget: sql`) and
 * expressions over a record (`expression`, also SQL). Completion offers SQL
 * keywords, the tables and columns of the step's connection (SQL) or the
 * fields the step receives (expression).
 */
import { PostgreSQL, sql, type SQLNamespace } from "@codemirror/lang-sql";
import type { WidgetProps } from "@rjsf/utils";
import CodeMirror, { EditorView } from "@uiw/react-codemirror";
import { useMemo } from "react";

import { editorTheme } from "@/components/code/editor-theme";
import { contextOf } from "./form-context";

/** Editor features kept: only what helps a short query (no line numbers or folding). */
const BASIC_SETUP = { lineNumbers: false, foldGutter: false, highlightActiveLine: false, highlightActiveLineGutter: false };

/** What completion offers: the connection's tables for a query, the record's fields for an expression. */
export function completionSchema(expression: boolean, fields: readonly string[], tables: SQLNamespace): SQLNamespace {
  return expression ? [...fields] : tables;
}

/**
 * The text an edit leaves: an emptied editor clears an optional key (it is
 * left out of the file) but stays an empty text for a required one.
 */
export function editedValue(text: string, required: boolean | undefined): string | undefined {
  return text === "" && !required ? undefined : text;
}

/** The code editor itself; `expression` picks expression completion over table completion. */
function CodeWidget({ expression, ...props }: WidgetProps & { expression: boolean }) {
  const { id, value, required, disabled, readonly, placeholder, label, rawErrors, onChange, onBlur, onFocus, registry } = props;
  const { fields, tables } = contextOf(registry.formContext);
  const extensions = useMemo(
    () => [
      sql({ dialect: PostgreSQL, upperCaseKeywords: true, schema: completionSchema(expression, fields, tables) }),
      EditorView.lineWrapping,
      EditorView.contentAttributes.of({ "aria-label": label, id, "aria-invalid": String(Boolean(rawErrors?.length)) }),
      ...editorTheme,
    ],
    [expression, fields, tables, label, id, rawErrors?.length],
  );
  return (
    <div className="rounded-lg border border-input aria-invalid:border-destructive focus-within:border-ring focus-within:ring-3 focus-within:ring-ring/50" aria-invalid={Boolean(rawErrors?.length)}>
      <CodeMirror
        value={typeof value === "string" ? value : ""}
        theme="none"
        basicSetup={BASIC_SETUP}
        extensions={extensions}
        editable={!disabled && !readonly}
        placeholder={placeholder || (expression ? "price * quantity" : "SELECT …")}
        minHeight={expression ? "2rem" : "5rem"}
        onChange={(text) => onChange(editedValue(text, required))}
        onBlur={() => onBlur(id, value)}
        onFocus={() => onFocus(id, value)}
      />
    </div>
  );
}

/** Widget for `x-smeltd-widget: sql`: a query, completed with the connection's tables. */
export function SqlWidget(props: WidgetProps) {
  return <CodeWidget {...props} expression={false} />;
}

/** Widget for `x-smeltd-widget: expression`: an SQL expression over the record's fields. */
export function ExpressionWidget(props: WidgetProps) {
  return <CodeWidget {...props} expression />;
}
