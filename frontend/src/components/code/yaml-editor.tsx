"use client";

/**
 * YAML code editor: CodeMirror 6 with YAML highlighting and problems shown
 * inline (underline + gutter mark + hover text). The problems come from the
 * caller (the engine's check), not from the editor, so they say exactly what
 * a run would say.
 */
import { yaml } from "@codemirror/lang-yaml";
import { type Diagnostic, lintGutter, setDiagnostics } from "@codemirror/lint";
import CodeMirror, { EditorView, type Text } from "@uiw/react-codemirror";
import { useEffect, useMemo, useState } from "react";

import { editorTheme } from "./editor-theme";

/** One problem to show: where (1-based line and column, when known) and what. */
export type Problem = { line: number | null; column: number | null; severity: "error" | "warning"; message: string };

/**
 * The editor's diagnostics for `problems` in `doc`. A problem without a line
 * marks the first line; a line or column past the end is clamped, so a
 * report about an older text still lands somewhere sensible.
 */
export function toDiagnostics(doc: Text, problems: readonly Problem[]): Diagnostic[] {
  return problems.map((p) => {
    const line = doc.line(Math.min(Math.max(p.line ?? 1, 1), doc.lines));
    const from = Math.min(line.from + Math.max((p.column ?? 1) - 1, 0), line.to);
    // Mark to the end of the line from the column: a single point is hard to see.
    return { from, to: line.to > from ? line.to : from, severity: p.severity, message: p.message };
  });
}

/** Props of {@link YamlEditor}. */
export type YamlEditorProps = {
  /** The text shown. */
  value: string;
  /** Gets every edit, as the whole new text (never called when `readOnly`). */
  onChange?: (text: string) => void;
  /** Problems to mark in the text. */
  problems?: readonly Problem[];
  /** Accessible name of the text area. */
  label: string;
  /** Shows the text without letting it be edited (a definition as it ran). */
  readOnly?: boolean;
};

/** No problems: one shared empty list, so the effect below doesn't rerun for nothing. */
const NONE: readonly Problem[] = [];

/**
 * The editor; `problems` are re-marked whenever they, the text, or the view
 * change. The view is kept in state (not a ref) because CodeMirror creates
 * it after the first render: problems known up front must wait for it.
 */
export function YamlEditor({ value, onChange, problems = NONE, label, readOnly = false }: YamlEditorProps) {
  const [view, setView] = useState<EditorView | null>(null);
  const extensions = useMemo(
    () => [yaml(), lintGutter(), EditorView.contentAttributes.of({ "aria-label": label }), ...editorTheme],
    [label],
  );
  useEffect(() => {
    if (view) view.dispatch(setDiagnostics(view.state, toDiagnostics(view.state.doc, problems)));
  }, [view, problems, value]);
  return (
    <CodeMirror
      onCreateEditor={setView}
      className="h-full min-h-0 text-xs"
      height="100%"
      value={value}
      theme="none"
      extensions={extensions}
      onChange={onChange}
      readOnly={readOnly}
    />
  );
}
