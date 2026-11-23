"use client";

/**
 * YAML code editor: CodeMirror 6 with YAML highlighting and problems shown
 * inline (underline + gutter mark + hover text). The problems come from the
 * caller (the engine's check), not from the editor, so they say exactly what
 * a run would say.
 */
import { yaml } from "@codemirror/lang-yaml";
import { type Diagnostic, lintGutter, setDiagnostics } from "@codemirror/lint";
import CodeMirror, { EditorView, type ReactCodeMirrorRef, type Text } from "@uiw/react-codemirror";
import { useEffect, useMemo, useRef } from "react";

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
  /** Gets every edit, as the whole new text. */
  onChange: (text: string) => void;
  /** Problems to mark in the text. */
  problems?: readonly Problem[];
  /** Accessible name of the text area. */
  label: string;
};

/** No problems: one shared empty list, so the effect below doesn't rerun for nothing. */
const NONE: readonly Problem[] = [];

/** The editor; `problems` are re-marked whenever they or the text change. */
export function YamlEditor({ value, onChange, problems = NONE, label }: YamlEditorProps) {
  const ref = useRef<ReactCodeMirrorRef>(null);
  const extensions = useMemo(
    () => [yaml(), lintGutter(), EditorView.contentAttributes.of({ "aria-label": label }), ...editorTheme],
    [label],
  );
  useEffect(() => {
    const view = ref.current?.view;
    if (view) view.dispatch(setDiagnostics(view.state, toDiagnostics(view.state.doc, problems)));
  }, [problems, value]);
  return (
    <CodeMirror
      ref={ref}
      className="h-full min-h-0 text-xs"
      height="100%"
      value={value}
      theme="none"
      extensions={extensions}
      onChange={onChange}
    />
  );
}
