import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { SidebarProvider } from "@/components/ui/sidebar";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import { RunsPage } from "./runs-page";

const nav = vi.hoisted(() => ({ query: "", replace: vi.fn(), push: vi.fn() }));
vi.mock("next/navigation", () => ({
  useSearchParams: () => new URLSearchParams(nav.query),
  useRouter: () => ({ replace: nav.replace, push: nav.push }),
  usePathname: () => "/runs",
}));

startMswServer();
beforeEach(() => {
  nav.replace.mockClear();
  server.use(
    http.get(`${API}/files`, () => HttpResponse.json({ files: [] })),
    http.get(`${API}/schedules`, () => HttpResponse.json({ schedules: [] })),
    http.get("/api/config", () => HttpResponse.json({ public_api_url: null })),
  );
});

/** Renders the page at `/runs?<query>` inside the sidebar context its header needs. */
function renderAt(query: string) {
  nav.query = query;
  return renderWithQuery(
    <SidebarProvider>
      <RunsPage />
    </SidebarProvider>,
  );
}

describe("RunsPage", () => {
  it("lists runs under the URL's filter and puts a new filter in the URL", async () => {
    let asked = "";
    server.use(
      http.get(`${API}/runs`, ({ request }) => {
        asked = new URL(request.url).search;
        return HttpResponse.json([]);
      }),
    );
    renderAt("status=failed");

    expect(await screen.findByText("No runs")).toBeInTheDocument();
    expect(asked).toContain("status=failed");
    expect(screen.getByLabelText("Status")).toHaveValue("failed");
    await userEvent.selectOptions(screen.getByLabelText("Status"), "succeeded");
    expect(nav.replace).toHaveBeenCalledWith("/runs?status=succeeded");
  });

  it("opens the run the URL names", async () => {
    server.use(
      http.get(`${API}/runs/r7`, () =>
        HttpResponse.json({ run_id: "r7", status: "running", name: "seven", kind: "pipeline", started_at: "t", params: {}, steps: [] }),
      ),
    );
    renderAt("run=r7");

    expect(await screen.findByRole("heading", { name: "seven" })).toBeInTheDocument();
    expect(screen.queryByRole("group", { name: "Filter runs" })).not.toBeInTheDocument();
  });
});
