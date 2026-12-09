import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { SidebarProvider } from "@/components/ui/sidebar";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import { ConnectionsPage } from "./connections-page";

startMswServer();

/** Renders {@link ConnectionsPage} inside a sidebar context. */
function renderPage() {
  return renderWithQuery(
    <SidebarProvider>
      <ConnectionsPage />
    </SidebarProvider>,
  );
}

describe("ConnectionsPage", () => {
  it("shows empty state with New connection CTA and creates a connection", async () => {
    let savedBody: unknown;
    server.use(
      http.get(`${API}/connections`, () => HttpResponse.json({ connections: [] })),
      http.put(`${API}/connections/prod_pg`, async ({ request }) => {
        savedBody = await request.json();
        return HttpResponse.json({ name: "prod_pg", etag: "e1" }, { status: 201 });
      }),
    );

    renderPage();
    expect(await screen.findByText("No connections yet")).toBeInTheDocument();

    const buttons = screen.getAllByRole("button", { name: /New connection/i });
    await userEvent.click(buttons[0]);
    await userEvent.type(screen.getByPlaceholderText("prod_postgres"), "prod_pg");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => expect(savedBody).toMatchObject({ keys: { type: "postgres", host: "localhost", port: 5432 } }));
  });

  it("lists connections and runs a connectivity test", async () => {
    let tested = false;
    server.use(
      http.get(`${API}/connections`, () =>
        HttpResponse.json({ connections: [{ name: "warehouse", type: "postgres", ok: true }] }),
      ),
      http.post(`${API}/connections/test`, () => {
        tested = true;
        return HttpResponse.json({ ok: true, version: "PostgreSQL 16" });
      }),
    );

    renderPage();
    expect(await screen.findByText("warehouse")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: /Test/i }));
    await waitFor(() => expect(tested).toBe(true));
  });
});
