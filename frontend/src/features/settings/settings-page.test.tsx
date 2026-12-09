import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { SidebarProvider } from "@/components/ui/sidebar";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import { SettingsPage } from "./settings-page";

startMswServer();

/** Renders {@link SettingsPage} inside a sidebar context. */
function renderPage() {
  return renderWithQuery(
    <SidebarProvider>
      <SettingsPage />
    </SidebarProvider>,
  );
}

describe("SettingsPage", () => {
  it("lists secrets and allows adding a new secret", async () => {
    let savedValue: unknown;
    server.use(
      http.get(`${API}/secrets`, () => HttpResponse.json({ secrets: [] })),
      http.put(`${API}/secrets/DB_PASS`, async ({ request }) => {
        savedValue = await request.json();
        return HttpResponse.json({ name: "DB_PASS" }, { status: 201 });
      }),
    );

    renderPage();
    expect(await screen.findByText("No secrets yet")).toBeInTheDocument();

    const addButtons = screen.getAllByRole("button", { name: /Add secret/i });
    await userEvent.click(addButtons[0]);
    await userEvent.type(screen.getByPlaceholderText("PG_PASS"), "DB_PASS");
    await userEvent.type(screen.getByPlaceholderText("••••••••"), "s3cr3t");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => expect(savedValue).toEqual({ value: "s3cr3t" }));
  });

  it("switches to Environments tab and lists existing environments", async () => {
    server.use(
      http.get(`${API}/secrets`, () => HttpResponse.json({ secrets: ["API_KEY"] })),
      http.get(`${API}/environments`, () => HttpResponse.json({ environments: ["dev", "prod"] })),
    );

    renderPage();
    await userEvent.click(screen.getByRole("tab", { name: "Environments" }));
    expect(await screen.findByText("env/dev.yaml")).toBeInTheDocument();
    expect(screen.getByText("env/prod.yaml")).toBeInTheDocument();
  });
});
