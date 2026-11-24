/**
 * The engine's check of the definition being edited (`POST /validate`):
 * the same structure, graph and config checks a run makes, so the editor
 * and the canvas show what a run would refuse, as the user edits.
 */
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useDebounce } from "use-debounce";

import type { Problem } from "@/components/code";
import type { Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

/** Pause after the last edit before checking, so typing doesn't send a request per key. */
export const CHECK_DELAY_MS = 300;

/** The engine's answer: valid or not, and every problem with its location. */
export type Validation = Schema<"Validation">;

/** Query for the check of definition text `definition`. */
export function validationQuery(definition: string) {
  return {
    queryKey: smeltdKeys.validation(definition),
    queryFn: async ({ signal }: { signal: AbortSignal }) =>
      (
        await http.post<Validation>("/validate", definition, {
          signal,
          headers: { "Content-Type": "application/yaml" },
        })
      ).data,
    // A text's check never changes, only the text does.
    staleTime: Infinity,
    retry: false,
  };
}

/**
 * The check of `definition`, taken a moment after it stops changing. While
 * a newer text is checked, the last answer stays (no flicker of the marks).
 */
export function useValidation(definition: string): Validation | undefined {
  const [settled] = useDebounce(definition, CHECK_DELAY_MS);
  return useQuery({ ...validationQuery(settled), placeholderData: keepPreviousData }).data;
}

/** The problems of `validation` as the YAML editor marks them: summary, then detail when there is one. */
export function problemsOf(validation: Validation | undefined): Problem[] {
  return (validation?.issues ?? []).map((d) => ({
    line: d.location?.line ?? null,
    column: d.location?.column ?? null,
    severity: d.severity,
    message: d.detail ? `${d.summary}\n${d.detail}` : d.summary,
  }));
}

/** What the canvas badges on one step: its problem count by severity, and their summaries. */
export type StepProblems = {
  /** Errors: the definition can't run until they are fixed. */
  errors: number;
  /** Warnings: the definition runs, but something looks off. */
  warnings: number;
  /** One line per problem (summary, then detail when there is one), errors first. */
  messages: string[];
};

/**
 * The problems of `validation` grouped by the step they name
 * (`location.step`); problems about the file as a whole are left to the
 * YAML pane. Steps without problems are absent.
 */
export function problemsByStep(validation: Validation | undefined): ReadonlyMap<string, StepProblems> {
  const out = new Map<string, StepProblems>();
  const ordered = [...(validation?.issues ?? [])].sort((a, b) => Number(a.severity !== "error") - Number(b.severity !== "error"));
  for (const d of ordered) {
    const step = d.location?.step;
    if (!step) continue;
    const at = out.get(step) ?? { errors: 0, warnings: 0, messages: [] };
    if (d.severity === "error") at.errors += 1;
    else at.warnings += 1;
    at.messages.push(d.detail ? `${d.summary}: ${d.detail}` : d.summary);
    out.set(step, at);
  }
  return out;
}

/**
 * Why `validation` keeps the definition from running: its first error's
 * summary, or `null` (no error, or not checked yet: the run checks again).
 */
export function firstError(validation: Validation | undefined): string | null {
  return validation?.issues.find((d) => d.severity === "error")?.summary ?? null;
}
