import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { testClient } from "@/test/query";

import {
  deleteNotification,
  notificationQuery,
  notificationsQuery,
  saveNotification,
  testNotification,
} from "./api";
import { destination, utcTime } from "./describe";

startMswServer();

describe("notifications api", () => {
  it("lists notifications and reads one", async () => {
    const row = { name: "a", ok: true, last: {} };
    server.use(
      http.get(`${API}/notifications`, () => HttpResponse.json({ notifications: [row] })),
      http.get(`${API}/notifications/a%20b`, () => HttpResponse.json({ ...row, name: "a b", etag: '"e"', problems: [] })),
    );
    expect(await testClient().fetchQuery(notificationsQuery)).toEqual([row]);
    expect((await testClient().fetchQuery(notificationQuery("a b"))).etag).toBe('"e"');
  });

  it("creates only when new, replaces only the revision it read", async () => {
    const seen: [string | null, string | null, unknown][] = [];
    server.use(
      http.put(`${API}/notifications/n`, async ({ request }) => {
        seen.push([request.headers.get("If-Match"), request.headers.get("If-None-Match"), await request.json()]);
        return HttpResponse.json({ name: "n", etag: '"2"' });
      }),
    );
    const n = { channel: { type: "webhook" as const, url: "https://x" } };
    expect(await saveNotification("n", n, null)).toEqual({ name: "n", etag: '"2"' });
    await saveNotification("n", n, '"1"');
    expect(seen).toEqual([
      [null, "*", n],
      ['"1"', null, n],
    ]);
  });

  it("deletes whatever the revision", async () => {
    let match: string | null = null;
    server.use(
      http.delete(`${API}/notifications/n`, ({ request }) => {
        match = request.headers.get("If-Match");
        return new HttpResponse(null, { status: 204 });
      }),
    );
    await deleteNotification("n");
    expect(match).toBe("*");
  });

  it("sends a test with its name, or none for an unnamed draft", async () => {
    const bodies: unknown[] = [];
    server.use(
      http.post(`${API}/notifications/test`, async ({ request }) => {
        bodies.push(await request.json());
        return HttpResponse.json({ ok: false, error: "The webhook answered HTTP 500." });
      }),
    );
    const n = { channel: { type: "webhook" as const, url: "https://x" } };
    expect(await testNotification("ops", n, "succeeded")).toEqual({ ok: false, error: "The webhook answered HTTP 500." });
    await testNotification("", n, "failed");
    expect(bodies).toEqual([
      { name: "ops", notification: n, event: "succeeded" },
      { name: null, notification: n, event: "failed" },
    ]);
  });
});

describe("notification words", () => {
  it("says where a notification goes", () => {
    expect(destination({ channel: { type: "webhook", url: "u" } })).toBe("JSON webhook");
    expect(destination({ channel: { type: "webhook", url: "u", format: "slack" } })).toBe("Slack webhook");
    expect(destination({ channel: { type: "webhook", url: "u", body: { a: 1 } } })).toBe("Webhook (custom body)");
    expect(destination({ channel: { type: "email", server: { host: "h" }, from: "f", to: ["a@x", "b@x"] } })).toBe(
      "Email to a@x, b@x",
    );
  });

  it("shows send times in UTC, and odd text as is", () => {
    expect(utcTime("2026-11-25T19:05:00Z")).toBe("25 Nov 2026, 19:05 UTC");
    expect(utcTime("soon")).toBe("soon");
  });
});
