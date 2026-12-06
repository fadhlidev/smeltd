import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { describe, expect, it, vi } from "vitest";

import { TooltipProvider } from "@/components/ui/tooltip";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import type { CatalogPlugin, InstalledPlugin } from "./api";
import { PluginsPage } from "./plugins-page";

vi.mock("@/features/shell", () => ({
  PageHeader: ({ title, action }: { title: string; action?: React.ReactNode }) => (
    <header>
      <h1>{title}</h1>
      {action}
    </header>
  ),
}));

startMswServer();

const SAMPLE_PLUGIN: InstalledPlugin = {
  id: "acme-mask",
  name: "Acme Mask",
  version: "1.0.0",
  kind: "node",
  description: "Masks PII fields",
  wasm_file: "acme-mask.wasm",
  sha256: "abc123",
  enabled: true,
  installed_at: "2026-12-06T10:00:00Z",
};

const SAMPLE_CATALOG: CatalogPlugin[] = [
  {
    id: "smeltd-pii-mask",
    name: "PII Masker",
    version: "0.1.0",
    kind: "node",
    description: "Masks emails and phone numbers.",
    url: "https://registry.smeltd.io/plugins/smeltd-pii-mask",
  },
];

/** Renders {@link PluginsPage} wrapped in TooltipProvider and QueryClientProvider. */
function renderPlugins() {
  return renderWithQuery(
    <TooltipProvider>
      <PluginsPage />
    </TooltipProvider>,
  );
}

describe("PluginsPage", () => {
  it("lists installed plugins and registry catalog, and toggles and uninstalls plugins", async () => {
    let plugins: InstalledPlugin[] = [{ ...SAMPLE_PLUGIN }];
    server.use(
      http.get(`${API}/plugins`, () => HttpResponse.json(plugins)),
      http.get(`${API}/plugins/catalog`, () => HttpResponse.json(SAMPLE_CATALOG)),
      http.patch(`${API}/plugins/:id`, async ({ params, request }) => {
        const body = (await request.json()) as { enabled: boolean };
        plugins = plugins.map((p) => (p.id === params.id ? { ...p, enabled: body.enabled } : p));
        return HttpResponse.json(plugins[0]);
      }),
      http.delete(`${API}/plugins/:id`, ({ params }) => {
        plugins = plugins.filter((p) => p.id !== params.id);
        return new HttpResponse(null, { status: 204 });
      }),
    );

    renderPlugins();

    expect(await screen.findByText("Acme Mask")).toBeInTheDocument();
    expect(screen.getByText("Enabled")).toBeInTheDocument();
    expect(screen.getByText("PII Masker")).toBeInTheDocument();

    // Disable plugin
    await userEvent.click(screen.getByRole("button", { name: "Disable Acme Mask" }));
    expect(await screen.findByText("Disabled")).toBeInTheDocument();

    // Uninstall plugin
    await userEvent.click(screen.getByRole("button", { name: "Uninstall Acme Mask" }));
    expect(await screen.findByText("No plugins installed")).toBeInTheDocument();
  });

  it("installs a new plugin through the install dialog", async () => {
    let plugins: InstalledPlugin[] = [];
    server.use(
      http.get(`${API}/plugins`, () => HttpResponse.json(plugins)),
      http.get(`${API}/plugins/catalog`, () => HttpResponse.json([])),
      http.post(`${API}/plugins/install`, async ({ request }) => {
        const body = (await request.json()) as {
          id: string;
          name: string;
          version: string;
          kind: string;
        };
        const created: InstalledPlugin = {
          ...SAMPLE_PLUGIN,
          id: body.id,
          name: body.name,
          version: body.version,
          kind: body.kind,
        };
        plugins = [created];
        return HttpResponse.json(created, { status: 201 });
      }),
    );

    renderPlugins();
    expect(await screen.findByText("No plugins installed")).toBeInTheDocument();

    const installBtns = screen.getAllByRole("button", { name: "Install" });
    await userEvent.click(installBtns[0]);

    await userEvent.type(screen.getByLabelText("ID"), "custom-geo");
    await userEvent.type(screen.getByLabelText("Name"), "Geo Lookup");
    await userEvent.type(screen.getByLabelText("WASM (base64)"), "AGFzbQE=");

    const dialogInstall = screen.getAllByRole("button", { name: "Install" }).at(-1);
    if (!dialogInstall) throw new Error("missing submit button");
    await userEvent.click(dialogInstall);

    await waitFor(() => expect(screen.getByText("Geo Lookup")).toBeInTheDocument());
  });
});
