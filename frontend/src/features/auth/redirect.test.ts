import { HttpResponse, http as mock } from "msw";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { http } from "@/lib/smeltd/http";
import { API, server, startMswServer } from "@/test/msw";

const nav = vi.hoisted(() => ({ go: vi.fn(), signInUrl: vi.fn(() => "/login?next=%2Fruns") }));
vi.mock("./navigate", () => nav);

import { redirectOnUnauthorized } from "./redirect";

startMswServer();
beforeEach(() => nav.go.mockClear());

describe("redirectOnUnauthorized", () => {
  it("sends API 401s to sign-in and still rejects", async () => {
    server.use(mock.get(`${API}/runs`, () => HttpResponse.json({}, { status: 401 })));
    const stop = redirectOnUnauthorized(http);
    await expect(http.get("/runs")).rejects.toMatchObject({ response: { status: 401 } });
    expect(nav.go).toHaveBeenCalledWith("/login?next=%2Fruns");
    stop();
    nav.go.mockClear();
    await expect(http.get("/runs")).rejects.toBeTruthy();
    expect(nav.go).not.toHaveBeenCalled();
  });

  it("leaves other failures and Studio's own routes alone", async () => {
    server.use(
      mock.get(`${API}/runs`, () => HttpResponse.json({}, { status: 403 })),
      mock.post("/api/session", () => HttpResponse.json({}, { status: 401 })),
    );
    const stop = redirectOnUnauthorized(http);
    await expect(http.get("/runs")).rejects.toBeTruthy();
    await expect(http.post("/api/session", {}, { baseURL: "" })).rejects.toBeTruthy();
    expect(nav.go).not.toHaveBeenCalled();
    stop();
  });
});
