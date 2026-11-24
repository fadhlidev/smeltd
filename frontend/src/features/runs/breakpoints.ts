/**
 * Breakpoints of a pipeline run: one condition per step, written in the
 * same form as a filter's `condition:`. The run pauses when a step is about
 * to send a record that matches, until it is resumed. Pure helpers to read
 * the dialog's inputs into a breakpoint and to describe one in words.
 */

/** Comparisons a breakpoint can use, as the engine names them. */
export const BREAK_OPS = [
  "eq",
  "ne",
  "lt",
  "le",
  "gt",
  "ge",
  "in",
  "is_null",
  "is_not_null",
  "contains",
  "starts_with",
  "ends_with",
  "matches",
] as const;

/** One comparison of {@link BREAK_OPS}. */
export type BreakOp = (typeof BREAK_OPS)[number];

/** How each comparison reads in a label. */
export const OP_WORDS: Record<BreakOp, string> = {
  eq: "=",
  ne: "≠",
  lt: "<",
  le: "≤",
  gt: ">",
  ge: "≥",
  in: "in",
  is_null: "is empty",
  is_not_null: "is not empty",
  contains: "contains",
  starts_with: "starts with",
  ends_with: "ends with",
  matches: "matches",
};

/** A value a condition compares with. */
export type BreakValue = string | number | boolean;

/** A breakpoint as `POST /runs` takes it. */
export type Breakpoint = {
  /** Step whose outgoing records are checked. */
  step: string;
  condition: { field: string; op: BreakOp; value?: BreakValue | BreakValue[] };
};

/** Whether `op` compares with nothing (a value would be refused). */
export function takesNoValue(op: BreakOp): boolean {
  return op === "is_null" || op === "is_not_null";
}

/** `text` as a JSON scalar: numbers and `true`/`false` as such, anything else as text. */
function scalar(text: string): BreakValue {
  if (/^-?\d+(\.\d+)?$/.test(text)) return Number(text);
  if (text === "true" || text === "false") return text === "true";
  return text;
}

/**
 * The breakpoint on `step` that the dialog's inputs describe: `value` is
 * a comma-separated list for `in`, dropped for the empty tests, else one
 * value. The field is trimmed; `null` when it is blank.
 */
export function readBreakpoint(step: string, field: string, op: BreakOp, value: string): Breakpoint | null {
  const name = field.trim();
  if (name === "") return null;
  if (takesNoValue(op)) return { step, condition: { field: name, op } };
  const v = op === "in" ? value.split(",").map((s) => s.trim()).filter(Boolean).map(scalar) : scalar(value.trim());
  return { step, condition: { field: name, op, value: v } };
}

/** The value of `bp` as the dialog's text input shows it. */
export function valueText(bp: Breakpoint): string {
  const v = bp.condition.value;
  if (v === undefined) return "";
  return Array.isArray(v) ? v.map(String).join(", ") : String(v);
}

/** `bp`'s condition in words, e.g. `age > 100` or `name is empty`. */
export function describeBreakpoint(bp: Breakpoint): string {
  const { field, op } = bp.condition;
  if (takesNoValue(op)) return `${field} ${OP_WORDS[op]}`;
  const v = bp.condition.value;
  const shown = Array.isArray(v) ? `[${v.map(String).join(", ")}]` : String(v ?? "");
  return `${field} ${OP_WORDS[op]} ${shown}`;
}

/** The breakpoints of `all` on steps the pipeline still has, in step order; none for a workflow (`steps` null). */
export function activeBreakpoints(all: Readonly<Record<string, Breakpoint>> | undefined, steps: readonly string[] | null): Breakpoint[] {
  if (!all || steps === null) return [];
  return steps.flatMap((s) => (all[s] ? [all[s]] : []));
}
