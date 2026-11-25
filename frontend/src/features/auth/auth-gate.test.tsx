import { screen, waitFor } from "@testing-library/react";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

const nav = vi.hoisted(() => ({ go: vi.fn(), signInUrl: vi.fn(() => "/login") }));
vi.mock("./navigate", () => nav);

import { AuthGate } from "./auth-gate";

startMswServer();
beforeEach(() => nav.go.mockClear());

/** Answers `GET /auth/me` with `status` and `body`. */
const me = (status: number, body: unknown) =>
  server.use(http.get(`${API}/auth/me`, () => HttpResponse.json(body as object, { status })));

describe("AuthGate", () => {
  it("shows the page once signed in", async () => {
    me(200, { enabled: true, user: "ana", role: "viewer" });
    renderWithQuery(<AuthGate>page</AuthGate>);
    expect(screen.getByLabelText("Signing in")).toBeInTheDocument();
    expect(await screen.findByText("page")).toBeInTheDocument();
    expect(nav.go).not.toHaveBeenCalled();
  });

  it("sends to sign-in on 401 and keeps the page hidden", async () => {
    me(401, { error: { code: "unauthorized", message: "Sign in first." } });
    renderWithQuery(<AuthGate>page</AuthGate>);
    await waitFor(() => expect(nav.go).toHaveBeenCalledWith("/login"));
    expect(screen.queryByText("page")).not.toBeInTheDocument();
  });

  it("shows the page when the backend can't be reached", async () => {
    me(502, { error: { code: "backend_unreachable", message: "down" } });
    renderWithQuery(<AuthGate>page</AuthGate>);
    expect(await screen.findByText("page")).toBeInTheDocument();
    expect(nav.go).not.toHaveBeenCalled();
  });
});
