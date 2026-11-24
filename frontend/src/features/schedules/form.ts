/**
 * The schedule editor's form state and its conversion to and from a
 * {@link Schedule}. Everything the form holds is text, so inputs stay
 * controlled; {@link toSchedule} leaves out what is empty or default, so a
 * saved file only carries what the user set.
 */
import type { Schedule } from "./api";

/** Time zone of a schedule that names none. */
export const DEFAULT_TZ = "UTC";

/** Text fields of the editor. */
export type ScheduleForm = {
  /** Schedule name (`schedules/<name>.yaml`). */
  name: string;
  path: string;
  cron: string;
  timezone: string;
  env: string;
  /** `NAME=value` lines. */
  params: string;
  timeout: string;
  enabled: boolean;
  overlap: "skip" | "queue";
  misfire: "run_once" | "skip";
};

/** An empty form: daily at 02:00 UTC, the default policies. */
export const EMPTY_FORM: ScheduleForm = {
  name: "",
  path: "",
  cron: "0 2 * * *",
  timezone: DEFAULT_TZ,
  env: "",
  params: "",
  timeout: "",
  enabled: true,
  overlap: "skip",
  misfire: "run_once",
};

/** Names a schedule file may have (the engine's rule for names). */
const NAME = /^[A-Za-z0-9_][A-Za-z0-9_-]*$/;

/** Why `name` can't name a schedule; `null` when it can. */
export function nameProblem(name: string): string | null {
  if (name === "") return "Give the schedule a name.";
  return NAME.test(name) ? null : 'Use letters, digits, "_" and "-", not starting with "-".';
}

/** A parameter value as text: strings as they are, anything else as JSON. */
function paramText(v: unknown): string {
  return typeof v === "string" ? v : JSON.stringify(v);
}

/** The form showing the saved schedule `s` named `name`. */
export function fromSchedule(name: string, s: Schedule): ScheduleForm {
  return {
    name,
    path: s.path,
    cron: s.cron,
    timezone: s.timezone ?? DEFAULT_TZ,
    env: s.env ?? "",
    params: Object.entries(s.params ?? {})
      .map(([k, v]) => `${k}=${paramText(v)}`)
      .join("\n"),
    timeout: s.timeout ?? "",
    enabled: s.enabled ?? true,
    overlap: s.overlap ?? "skip",
    misfire: s.misfire ?? "run_once",
  };
}

/**
 * Reads `NAME=value` lines into parameter values (text, as a run takes
 * them). Blank lines are skipped.
 *
 * @throws Error naming the first line without a `NAME=`.
 */
export function parseParams(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [i, raw] of text.split("\n").entries()) {
    const line = raw.trim();
    if (line === "") continue;
    const eq = line.indexOf("=");
    const key = eq > 0 ? line.slice(0, eq).trim() : "";
    if (key === "") throw new Error(`Line ${i + 1} of the parameters needs NAME=value.`);
    out[key] = line.slice(eq + 1).trim();
  }
  return out;
}

/**
 * The schedule the form describes, without empty or default fields.
 *
 * @throws Error when the parameters can't be read (see {@link parseParams}).
 */
export function toSchedule(f: ScheduleForm): Schedule {
  const s: Schedule = { path: f.path.trim(), cron: f.cron.trim() };
  const tz = f.timezone.trim();
  if (tz !== "" && tz !== DEFAULT_TZ) s.timezone = tz;
  if (f.env.trim() !== "") s.env = f.env.trim();
  const params = parseParams(f.params);
  if (Object.keys(params).length > 0) s.params = params;
  if (f.timeout.trim() !== "") s.timeout = f.timeout.trim();
  if (!f.enabled) s.enabled = false;
  if (f.overlap !== "skip") s.overlap = f.overlap;
  if (f.misfire !== "run_once") s.misfire = f.misfire;
  return s;
}
