import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { SidebarProvider } from "@/components/ui/sidebar";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

const nav = vi.hoisted(() => ({ go: vi.fn() }));
vi.mock("./navigate", () => nav);

import { UserMenu } from "./user-menu";

startMswServer();
beforeEach(() => nav.go.mockClear());

/** Renders the menu inside the sidebar context it needs. */
function show() {
  return renderWithQuery(
    <SidebarProvider>
      <UserMenu />
    </SidebarProvider>,
  );
}

describe("UserMenu", () => {
  it("names the user and signs out", async () => {
    let out = false;
    server.use(
      http.get(`${API}/auth/me`, () => HttpResponse.json({ enabled: true, user: "ana", role: "admin" })),
      http.post(`${API}/auth/logout`, () => {
        out = true;
        return new HttpResponse(null, { status: 204 });
      }),
    );
    show();
    await userEvent.click(await screen.findByRole("button", { name: "Account" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Sign out" }));
    await waitFor(() => expect(nav.go).toHaveBeenCalledWith("/login"));
    expect(out).toBe(true);
  });

  it("says when signing out fails", async () => {
    server.use(
      http.get(`${API}/auth/me`, () => HttpResponse.json({ enabled: true, user: "ana", role: "viewer" })),
      http.post(`${API}/auth/logout`, () => HttpResponse.json({ error: { message: "nope" } }, { status: 500 })),
    );
    show();
    await userEvent.click(await screen.findByRole("button", { name: "Account" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Sign out" }));
    expect(await screen.findByText("Could not sign out: nope")).toBeInTheDocument();
    expect(nav.go).not.toHaveBeenCalled();
  });

  it("shows nothing while sign-in is off", async () => {
    server.use(http.get(`${API}/auth/me`, () => HttpResponse.json({ enabled: false, role: "admin" })));
    const { client } = show();
    await waitFor(() => expect(client.getQueryData(["smeltd", "me"])).toBeDefined());
    expect(screen.queryByRole("button", { name: "Account" })).not.toBeInTheDocument();
  });
});
