import fc from "fast-check";
import { describe, expect, it } from "vitest";

import type { Notification } from "./api";
import { EMPTY_FORM, fromNotification, nameProblem, parseBody, parseHeaders, toNotification } from "./form";

/** Text without line breaks, `:` or surrounding blanks: a value a line keeps as is. */
const word = fc.stringMatching(/^[A-Za-z0-9_.@/-]{1,12}$/);

/** A non-empty list of distinct words. */
const words = fc.uniqueArray(word, { minLength: 1, maxLength: 3 });

/** Run endings other than the default `[failed]`, in editor order. */
const on = fc
  .subarray(["succeeded", "failed", "cancelled"] as const, { minLength: 1 })
  .filter((e) => e.join() !== "failed")
  .map((e) => [...e]);

/** What every notification can set, written the way {@link toNotification} writes it. */
const common = fc.record(
  { on, paths: words, schedules: words, enabled: fc.constant(false) },
  { requiredKeys: [] },
);

/** Any webhook channel the form can show. */
const webhook = fc.record(
  {
    type: fc.constant("webhook" as const),
    url: word,
    format: fc.constantFrom("slack" as const, "teams" as const, "text" as const),
    headers: fc.dictionary(fc.stringMatching(/^[A-Za-z][A-Za-z-]{0,8}$/), word, { minKeys: 1 }),
    body: fc.dictionary(word, fc.oneof(word, fc.integer(), fc.boolean()), { minKeys: 1 }),
    timeout: fc.constantFrom("5s", "1m"),
  },
  { requiredKeys: ["type", "url"] },
);

/** Any email channel the form can show. */
const email = fc.record({
  type: fc.constant("email" as const),
  server: fc.record(
    {
      host: word,
      port: fc.integer({ min: 1, max: 65535 }),
      security: fc.constantFrom("tls" as const, "none" as const),
      user: word,
      password: fc.constantFrom("${secret:SMTP_PW}", "${secret:a1}"),
      timeout: fc.constantFrom("30s", "2m"),
    },
    { requiredKeys: ["host"] },
  ),
  from: word,
  to: words,
  subject: fc.option(word, { nil: undefined }),
  body: fc.option(fc.constantFrom("Run ${run.id}\nended", "x"), { nil: undefined }),
});

/** Any notification the form can show. */
const notification: fc.Arbitrary<Notification> = fc
  .tuple(common, fc.oneof(webhook, email))
  .map(([c, channel]) => {
    const n = { ...c, channel } as Notification;
    if (channel.type === "email") {
      for (const k of ["subject", "body"] as const) if (channel[k] === undefined) delete channel[k];
    }
    return n;
  });

describe("notification form", () => {
  it("round-trips every notification through the form", () => {
    fc.assert(
      fc.property(notification, (n) => {
        expect(toNotification(fromNotification("n", n))).toEqual(n);
      }),
    );
  });

  it("leaves defaults and empty fields out", () => {
    expect(toNotification({ ...EMPTY_FORM, url: " https://x ", paths: "\n \n" })).toEqual({
      channel: { type: "webhook", url: "https://x" },
    });
    expect(toNotification({ ...EMPTY_FORM, kind: "email", host: "h", from: "f", to: "a\n\nb" })).toEqual({
      channel: { type: "email", server: { host: "h" }, from: "f", to: ["a", "b"] },
    });
    expect(toNotification({ ...EMPTY_FORM, on: ["cancelled", "failed", "failed"] }).on).toEqual(["failed", "cancelled"]);
    expect(fromNotification("a", { channel: { type: "webhook", url: "u" } })).toEqual({ ...EMPTY_FORM, name: "a", url: "u" });
  });

  it("refuses what the engine would refuse, saying why", () => {
    expect(() => toNotification({ ...EMPTY_FORM, on: [] })).toThrow("at least one");
    const mail = { ...EMPTY_FORM, kind: "email" as const, host: "h", from: "f", to: "t" };
    expect(() => toNotification({ ...mail, password: "hunter2" })).toThrow("${secret:NAME}");
    expect(() => toNotification({ ...mail, port: "25x" })).toThrow("port");
    expect(() => toNotification({ ...mail, port: "70000" })).toThrow("port");
    expect(() => toNotification({ ...EMPTY_FORM, headers: "nope" })).toThrow("Line 1");
    expect(() => toNotification({ ...EMPTY_FORM, body: "[1]" })).toThrow("JSON object");
  });

  it("reads header lines and JSON bodies", () => {
    expect(parseHeaders(" A : 1 \n\nB: x:y")).toEqual({ A: "1", B: "x:y" });
    expect(() => parseHeaders("A: 1\n: v")).toThrow("Line 2");
    expect(parseBody("  ")).toBeNull();
    expect(parseBody('{"a": 1}')).toEqual({ a: 1 });
    expect(() => parseBody("{")).toThrow("isn't JSON");
    expect(() => parseBody("null")).toThrow("JSON object");
  });

  it("checks names like the engine", () => {
    expect(nameProblem("")).toMatch(/name/);
    expect(nameProblem("-a")).toMatch(/letters/);
    expect(nameProblem("ops_alerts-2")).toBeNull();
  });
});
