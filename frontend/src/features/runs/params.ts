/**
 * The run parameters a definition declares (`params:`), read from its text
 * for the run dialog, and the values typed for them turned into a request.
 * The engine converts and checks the values; this only lists the inputs.
 */
import { parseDocument } from "yaml";

/** One declared parameter, as the run dialog shows it. */
export type DeclaredParam = {
  name: string;
  /** Declared type (`string` when not given). */
  type: string;
  /** Default as text, `null` without one. */
  default: string | null;
  /** Whether every run must give a value. */
  required: boolean;
  description: string | null;
};

/** Keys of the full form; a mapping with any of them is one (any other value is a bare default). */
const FULL_KEYS = ["type", "default", "required", "description"];

/** `v` as the text an input shows: strings as they are, anything else as JSON. */
function asText(v: unknown): string | null {
  if (v === undefined || v === null) return null;
  return typeof v === "string" ? v : JSON.stringify(v);
}

/** Whether `v` is a plain mapping. */
function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/** One declaration: the full form `{ type, default, required, description }` or a bare default. */
function declared(name: string, v: unknown): DeclaredParam {
  if (isRecord(v) && Object.keys(v).some((k) => FULL_KEYS.includes(k))) {
    return {
      name,
      type: typeof v.type === "string" ? v.type : "string",
      default: asText(v.default),
      required: v.required === true,
      description: typeof v.description === "string" ? v.description : null,
    };
  }
  return { name, type: "string", default: asText(v), required: false, description: null };
}

/** The parameters `source` declares, in file order; none when it can't be read. */
export function declaredParams(source: string): DeclaredParam[] {
  let root: unknown;
  try {
    const doc = parseDocument(source);
    if (doc.errors.length > 0) return [];
    // Resolving aliases can still throw (an alias before its anchor).
    root = doc.toJS();
  } catch {
    return [];
  }
  if (!isRecord(root) || !isRecord(root.params)) return [];
  return Object.entries(root.params).map(([name, v]) => declared(name, v));
}

/**
 * The values to send: only the parameters still declared and given a
 * non-blank value (a blank one falls back to the default). Text goes as
 * typed; the engine converts it to the declared type.
 */
export function paramValues(params: DeclaredParam[], typed: Readonly<Record<string, string>>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const p of params) {
    const v = typed[p.name];
    if (v !== undefined && v.trim() !== "") out[p.name] = v;
  }
  return out;
}

/** Required parameters without a value or a default: the run would be refused. */
export function missingParams(params: DeclaredParam[], typed: Readonly<Record<string, string>>): string[] {
  return params.filter((p) => p.required && p.default === null && !(typed[p.name] ?? "").trim()).map((p) => p.name);
}
