import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { testClient } from "@/test/query";

import { deleteSchedule, previewQuery, saveSchedule, scheduleQuery, schedulesQuery } from "./api";

startMswServer();

describe("schedules api", () => {
  it("lists schedules and reads one", async () => {
    server.use(
      http.get(`${API}/schedules`, () => HttpResponse.json({ schedules: [{ name: "a", ok: true, next_runs: [], last: {} }] })),
      http.get(`${API}/schedules/a%20b`, () => HttpResponse.json({ name: "a b", etag: '"e"' })),
    );
    expect(await testClient().fetchQuery(schedulesQuery)).toEqual([{ name: "a", ok: true, next_runs: [], last: {} }]);
    expect((await testClient().fetchQuery(scheduleQuery("a b"))).etag).toBe('"e"');
  });

  it("creates only when new, replaces only the revision it read", async () => {
    const seen: [string | null, string | null, unknown][] = [];
    server.use(
      http.put(`${API}/schedules/n`, async ({ request }) => {
        seen.push([request.headers.get("If-Match"), request.headers.get("If-None-Match"), await request.json()]);
        return HttpResponse.json({ name: "n", etag: '"2"' });
      }),
    );
    const s = { path: "p.pipeline.yaml", cron: "@daily" };
    expect(await saveSchedule("n", s, null)).toEqual({ name: "n", etag: '"2"' });
    await saveSchedule("n", s, '"1"');
    expect(seen).toEqual([
      [null, "*", s],
      ['"1"', null, s],
    ]);
  });

  it("deletes whatever the revision", async () => {
    let match: string | null = null;
    server.use(
      http.delete(`${API}/schedules/n`, ({ request }) => {
        match = request.headers.get("If-Match");
        return new HttpResponse(null, { status: 204 });
      }),
    );
    await deleteSchedule("n");
    expect(match).toBe("*");
  });

  it("previews a pattern, and only once there is one", async () => {
    let body: unknown;
    server.use(
      http.post(`${API}/schedules/preview`, async ({ request }) => {
        body = await request.json();
        return HttpResponse.json({ description: "At 02:00", next_runs: ["2026-01-01T02:00:00Z"] });
      }),
    );
    const req = { cron: "0 2 * * *", timezone: null };
    expect((await testClient().fetchQuery(previewQuery(req))).next_runs).toHaveLength(1);
    expect(body).toEqual(req);
    expect(previewQuery({ cron: " " }).enabled).toBe(false);
  });
});
