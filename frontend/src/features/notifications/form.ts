/**
 * The notification editor's form state and its conversion to and from a
 * {@link Notification}. Everything the form holds is text (or flags), so
 * inputs stay controlled; {@link toNotification} leaves out what is empty
 * or default, so a saved file only carries what the user set.
 */
import type { Notification, RunEvent } from "./api";

/** Run endings in the order the editor shows them. */
export const EVENTS: readonly RunEvent[] = ["succeeded", "failed", "cancelled"];

/** Run endings a notification goes out for when it names none. */
const DEFAULT_ON: readonly RunEvent[] = ["failed"];

/** Text fields of the editor, for both channel kinds. */
export type NotificationForm = {
  /** Notification name (`notifications/<name>.yaml`). */
  name: string;
  kind: "webhook" | "email";
  on: RunEvent[];
  enabled: boolean;
  /** Project files whose runs count, one per line; empty = every run. */
  paths: string;
  /** Schedules whose runs count, one per line; empty = any run. */
  schedules: string;
  /** Webhook URL. */
  url: string;
  format: "json" | "slack" | "teams" | "text";
  /** `Name: value` lines. */
  headers: string;
  /** Custom JSON body; empty for the `format` one. */
  body: string;
  /** Webhook or SMTP timeout, e.g. `30s`. */
  timeout: string;
  host: string;
  port: string;
  security: "starttls" | "tls" | "none";
  user: string;
  password: string;
  from: string;
  /** Recipients, one per line. */
  to: string;
  subject: string;
  /** Email text; empty for the default summary. */
  message: string;
};

/** An empty form: a JSON webhook sent when runs fail. */
export const EMPTY_FORM: NotificationForm = {
  name: "",
  kind: "webhook",
  on: [...DEFAULT_ON],
  enabled: true,
  paths: "",
  schedules: "",
  url: "",
  format: "json",
  headers: "",
  body: "",
  timeout: "",
  host: "",
  port: "",
  security: "starttls",
  user: "",
  password: "",
  from: "",
  to: "",
  subject: "",
  message: "",
};

/** Names a notification file may have (the engine's rule for names). */
const NAME = /^[A-Za-z0-9_][A-Za-z0-9_-]*$/;

/** A `${secret:NAME}` reference, the only form a password may take. */
const SECRET_REF = /^\$\{secret:[A-Za-z_][A-Za-z0-9_]*\}$/;

/** Why `name` can't name a notification; `null` when it can. */
export function nameProblem(name: string): string | null {
  if (name === "") return "Give the notification a name.";
  return NAME.test(name) ? null : 'Use letters, digits, "_" and "-", not starting with "-".';
}

/** Non-blank trimmed lines of `text`. */
function lines(text: string): string[] {
  return text
    .split("\n")
    .map((l) => l.trim())
    .filter((l) => l !== "");
}

/** `events` in editor order, without repeats. */
function ordered(events: readonly RunEvent[]): RunEvent[] {
  return EVENTS.filter((e) => events.includes(e));
}

/** The form showing the saved notification `n` named `name`. */
export function fromNotification(name: string, n: Notification): NotificationForm {
  const f: NotificationForm = {
    ...EMPTY_FORM,
    name,
    on: ordered(n.on ?? DEFAULT_ON),
    enabled: n.enabled ?? true,
    paths: (n.paths ?? []).join("\n"),
    schedules: (n.schedules ?? []).join("\n"),
  };
  const c = n.channel;
  if (c.type === "webhook") {
    return {
      ...f,
      url: c.url,
      format: c.format ?? "json",
      headers: Object.entries(c.headers ?? {})
        .map(([k, v]) => `${k}: ${v}`)
        .join("\n"),
      body: c.body ? JSON.stringify(c.body, null, 2) : "",
      timeout: c.timeout ?? "",
    };
  }
  const s = c.server;
  return {
    ...f,
    kind: "email",
    host: s.host,
    port: s.port == null ? "" : String(s.port),
    security: s.security ?? "starttls",
    user: s.user ?? "",
    password: s.password ?? "",
    timeout: s.timeout ?? "",
    from: c.from,
    to: c.to.join("\n"),
    subject: c.subject ?? "",
    message: c.body ?? "",
  };
}

/**
 * Reads `Name: value` lines into headers. Blank lines are skipped.
 *
 * @throws Error naming the first line without a `Name:`.
 */
export function parseHeaders(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [i, raw] of text.split("\n").entries()) {
    const line = raw.trim();
    if (line === "") continue;
    const colon = line.indexOf(":");
    const key = colon > 0 ? line.slice(0, colon).trim() : "";
    if (key === "") throw new Error(`Line ${i + 1} of the headers needs Name: value.`);
    out[key] = line.slice(colon + 1).trim();
  }
  return out;
}

/**
 * Reads a custom JSON body: empty text is none.
 *
 * @throws Error when it isn't a JSON object.
 */
export function parseBody(text: string): Record<string, unknown> | null {
  if (text.trim() === "") return null;
  let v: unknown;
  try {
    v = JSON.parse(text);
  } catch (err) {
    throw new Error(`The body isn't JSON: ${(err as Error).message}`);
  }
  if (typeof v !== "object" || v === null || Array.isArray(v)) throw new Error("The body must be a JSON object.");
  return v as Record<string, unknown>;
}

/** The webhook channel the form describes, without defaults. */
function webhook(f: NotificationForm): Notification["channel"] {
  const c: Notification["channel"] = { type: "webhook", url: f.url.trim() };
  if (f.format !== "json") c.format = f.format;
  const headers = parseHeaders(f.headers);
  if (Object.keys(headers).length > 0) c.headers = headers;
  const body = parseBody(f.body);
  if (body) c.body = body;
  if (f.timeout.trim() !== "") c.timeout = f.timeout.trim();
  return c;
}

/**
 * The email channel the form describes, without defaults.
 *
 * @throws Error on a port that isn't a number or a written-out password.
 */
function email(f: NotificationForm): Notification["channel"] {
  const server: Extract<Notification["channel"], { type: "email" }>["server"] = { host: f.host.trim() };
  const port = f.port.trim();
  if (port !== "") {
    if (!/^\d+$/.test(port) || Number(port) > 65535) throw new Error("The port must be a number up to 65535.");
    server.port = Number(port);
  }
  if (f.security !== "starttls") server.security = f.security;
  if (f.user.trim() !== "") server.user = f.user.trim();
  const password = f.password.trim();
  if (password !== "") {
    if (!SECRET_REF.test(password)) throw new Error("Give the password as ${secret:NAME}; store the value under Secrets.");
    server.password = password;
  }
  if (f.timeout.trim() !== "") server.timeout = f.timeout.trim();
  const c: Notification["channel"] = { type: "email", server, from: f.from.trim(), to: lines(f.to) };
  if (f.subject.trim() !== "") c.subject = f.subject.trim();
  if (f.message.trim() !== "") c.body = f.message;
  return c;
}

/**
 * The notification the form describes, without empty or default fields.
 *
 * @throws Error when no run ending is picked, or the headers, body, port or
 *   password can't be used (see {@link parseHeaders}, {@link parseBody}).
 */
export function toNotification(f: NotificationForm): Notification {
  const on = ordered(f.on);
  if (on.length === 0) throw new Error("Pick at least one way a run ends.");
  const n: Notification = { channel: f.kind === "webhook" ? webhook(f) : email(f) };
  if (on.join() !== DEFAULT_ON.join()) n.on = on;
  const paths = lines(f.paths);
  if (paths.length > 0) n.paths = paths;
  const schedules = lines(f.schedules);
  if (schedules.length > 0) n.schedules = schedules;
  if (!f.enabled) n.enabled = false;
  return n;
}
