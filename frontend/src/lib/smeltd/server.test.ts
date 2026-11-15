import { describe, expect, it, vi } from "vitest";

import { getBackendStatus } from "@/lib/smeltd/server";

/** Replaces global `fetch` with a mock and returns it for assertions. */
function mockFetch(impl: (...args: unknown[]) => Promise<Response>) {
  const fn = vi.fn(impl);
  vi.stubGlobal("fetch", fn);
  return fn;
}

describe("getBackendStatus", () => {
  it("returns name and version from the backend", async () => {
    vi.stubEnv("SMELTD_API_URL", "http://backend:8080/");
    const fetch = mockFetch(async () => Response.json({ name: "smeltd", version: "0.1.0" }));
    await expect(getBackendStatus()).resolves.toEqual({ ok: true, name: "smeltd", version: "0.1.0" });
    expect(fetch.mock.calls[0]?.[0]).toBe("http://backend:8080/api/v1/version");
  });

  it("reports non-2xx responses as HTTP status", async () => {
    mockFetch(async () => new Response("down", { status: 503 }));
    await expect(getBackendStatus()).resolves.toEqual({ ok: false, error: "HTTP 503" });
  });

  it("reports network errors by message", async () => {
    mockFetch(async () => {
      throw new TypeError("fetch failed");
    });
    await expect(getBackendStatus()).resolves.toEqual({ ok: false, error: "fetch failed" });
  });

  it("reports non-Error throws as unreachable", async () => {
    mockFetch(() => Promise.reject("boom"));
    await expect(getBackendStatus()).resolves.toEqual({ ok: false, error: "unreachable" });
  });

  it("reports an invalid JSON body as an error instead of throwing", async () => {
    mockFetch(async () => new Response("not json", { status: 200 }));
    const status = await getBackendStatus();
    expect(status.ok).toBe(false);
  });
});
