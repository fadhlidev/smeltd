import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

const nav = vi.hoisted(() => ({ go: vi.fn(), safeNext: vi.fn((n: string | null) => n ?? "/projects") }));
vi.mock("./navigate", () => nav);
const query = vi.hoisted(() => ({ next: null as string | null }));
vi.mock("next/navigation", () => ({ useSearchParams: () => new URLSearchParams(query.next ? { next: query.next } : {}) }));

import { SignInPage } from "./sign-in-page";

startMswServer();
beforeEach(() => {
  nav.go.mockClear();
  query.next = null;
  server.use(http.get(`${API}/auth/me`, () => HttpResponse.json({}, { status: 401 })));
});

/** Fills the form and submits it. */
async function submit(user = "ana", password = "pw") {
  await userEvent.type(screen.getByLabelText("User name"), user);
  await userEvent.type(screen.getByLabelText("Password"), password);
  await userEvent.click(screen.getByRole("button", { name: "Sign in" }));
}

describe("SignInPage", () => {
  it("signs in and goes back to the page it came from", async () => {
    query.next = "/runs";
    let body: unknown;
    server.use(
      http.post(`${API}/auth/login`, async ({ request }) => {
        body = await request.json();
        return HttpResponse.json({ token: "tok", user: "ana", role: "editor" });
      }),
    );
    renderWithQuery(<SignInPage />);
    await submit();
    await waitFor(() => expect(nav.go).toHaveBeenCalledWith("/runs"));
    expect(body).toEqual({ user: "ana", password: "pw" });
  });

  it("shows the brand logo above the title", () => {
    const { container } = renderWithQuery(<SignInPage />);
    const title = screen.getByRole("heading", { name: "Sign in to smeltd Studio" });
    const logo = container.querySelector("img");
    expect(logo).not.toBeNull();
    expect(logo?.compareDocumentPosition(title)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
  });

  it("says a wrong login plainly and lets the user retry", async () => {
    server.use(http.post(`${API}/auth/login`, () => HttpResponse.json({ error: { code: "x", message: "m" } }, { status: 401 })));
    renderWithQuery(<SignInPage />);
    await submit();
    expect(await screen.findByRole("alert")).toHaveTextContent("Wrong user name or password.");
    expect(screen.getByRole("button", { name: "Sign in" })).toBeEnabled();
    expect(nav.go).not.toHaveBeenCalled();
  });

  it("shows other failures' messages", async () => {
    server.use(http.post(`${API}/auth/login`, () => HttpResponse.json({ error: { message: "backend down" } }, { status: 502 })));
    renderWithQuery(<SignInPage />);
    await submit();
    expect(await screen.findByRole("alert")).toHaveTextContent("backend down");
  });

  it("explains sign-in is off when the server says so", async () => {
    server.use(http.post(`${API}/auth/login`, () => HttpResponse.json({ error: { code: "auth_off", message: "off" } }, { status: 409 })));
    renderWithQuery(<SignInPage />);
    await submit();
    expect(await screen.findByRole("status")).toHaveTextContent("Sign-in is off");
    expect(screen.getByRole("link", { name: "Open Studio" })).toHaveAttribute("href", "/projects");
  });

  it("knows sign-in is off before anyone tries, and names who is signed in", async () => {
    server.use(http.get(`${API}/auth/me`, () => HttpResponse.json({ enabled: false, role: "admin" })));
    const off = renderWithQuery(<SignInPage />);
    expect(await screen.findByRole("status")).toHaveTextContent("smeltd user add");
    off.unmount();
    server.use(http.get(`${API}/auth/me`, () => HttpResponse.json({ enabled: true, user: "ana", role: "viewer" })));
    renderWithQuery(<SignInPage />);
    expect(await screen.findByText(/Signed in as ana/)).toBeInTheDocument();
  });
});
