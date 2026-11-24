import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { testClient } from "@/test/query";

import { cancelRun, environmentsQuery, isFinished, RUN_POLL_MS, runQuery, startRun } from "./api";

startMswServer();

describe("runs api", () => {
  it("knows which statuses are final", () => {
    for (const s of ["succeeded", "failed", "cancelled", "timed_out", "error"]) expect(isFinished(s)).toBe(true);
    for (const s of ["queued", "running", "cancelling"]) expect(isFinished(s)).toBe(false);
  });

  it("starts a run with the request as sent", async () => {
    let body: unknown;
    server.use(
      http.post(`${API}/runs`, async ({ request }) => {
        body = await request.json();
        return HttpResponse.json({ run_id: "r1", status: "running", name: "p", kind: "pipeline", started_at: "t" }, { status: 202 });
      }),
    );
    const started = await startRun({ path: "a.pipeline.yaml", definition: "x", env: "dev", params: { N: "3" } });
    expect(started.run_id).toBe("r1");
    expect(body).toEqual({ path: "a.pipeline.yaml", definition: "x", env: "dev", params: { N: "3" } });
  });

  it("treats stopping a run that already ended as done, other failures as errors", async () => {
    server.use(http.post(`${API}/runs/a%2Fb/cancel`, () => HttpResponse.json({ error: { message: "done" } }, { status: 409 })));
    await expect(cancelRun("a/b")).resolves.toBeUndefined();
    server.use(http.post(`${API}/runs/x/cancel`, () => HttpResponse.json({ error: { message: "gone" } }, { status: 404 })));
    await expect(cancelRun("x")).rejects.toThrow();
  });

  it("polls a run until it ends", () => {
    const interval = runQuery("r1").refetchInterval as (q: { state: { data?: { status: string } } }) => number | false;
    expect(interval({ state: {} })).toBe(RUN_POLL_MS);
    expect(interval({ state: { data: { status: "running" } } })).toBe(RUN_POLL_MS);
    expect(interval({ state: { data: { status: "succeeded" } } })).toBe(false);
  });

  it("lists environment names", async () => {
    server.use(http.get(`${API}/environments`, () => HttpResponse.json({ environments: ["dev", "prod"] })));
    expect(await testClient().fetchQuery(environmentsQuery)).toEqual(["dev", "prod"]);
  });
});
