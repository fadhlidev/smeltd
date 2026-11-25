import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { SidebarProvider } from "@/components/ui/sidebar";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import { SchedulesPage } from "./schedules-page";

startMswServer();

/** Renders the page inside the sidebar context its header needs. */
function renderPage() {
  return renderWithQuery(
    <SidebarProvider>
      <SchedulesPage />
    </SidebarProvider>,
  );
}

/** A listed schedule named `name` running `p.pipeline.yaml`. */
function row(name: string, extra: object = {}) {
  return {
    name,
    ok: true,
    schedule: { path: "p.pipeline.yaml", cron: "0 2 * * *", timezone: "Asia/Jakarta", enabled: true },
    description: "At 02:00",
    next_runs: ["2026-11-25T02:00:00+07:00"],
    last: {},
    ...extra,
  };
}

/** Answers for the editor's pickers and preview. */
function editorAnswers() {
  return [
    http.get(`${API}/files`, () =>
      HttpResponse.json({
        files: [
          { path: "p.pipeline.yaml", kind: "file" },
          { path: "w.workflow.yaml", kind: "file" },
          { path: "notes.md", kind: "file" },
        ],
      }),
    ),
    http.get(`${API}/environments`, () => HttpResponse.json({ environments: ["prod"] })),
    http.post(`${API}/schedules/preview`, async ({ request }) => {
      const { cron } = (await request.json()) as { cron: string };
      if (cron === "bad") return HttpResponse.json({ error: { message: "cron: not a pattern" } }, { status: 400 });
      return HttpResponse.json({ description: "x", next_runs: ["2026-11-25T02:00:00+07:00", "2026-11-26T02:00:00+07:00"] });
    }),
  ];
}

describe("SchedulesPage", () => {
  it("lists schedules with their next fire and last outcome", async () => {
    server.use(
      http.get(`${API}/schedules`, () =>
        HttpResponse.json({
          schedules: [
            row("nightly", { last: { outcome: "failed", fired_at: "2026-11-24T19:00:00Z", error: "boom" } }),
            row("off", { schedule: { path: "p.pipeline.yaml", cron: "@daily", enabled: false }, description: null }),
            { name: "broken", ok: false, next_runs: [], last: {} },
            row("new", { last: { outcome: "weird" } }),
          ],
        }),
      ),
    );
    renderPage();
    const nightly = (await screen.findByText("nightly")).closest("tr")!;
    expect(within(nightly).getByText("At 02:00")).toBeInTheDocument();
    expect(within(nightly).getByText("Wed 25 Nov 2026, 02:00 Asia/Jakarta")).toBeInTheDocument();
    expect(within(nightly).getByText(/Failed · Tue 24 Nov 2026, 19:00 UTC/)).toHaveAttribute("title", "boom");
    const off = screen.getByText("off").closest("tr")!;
    expect(within(off).getByText("Off")).toBeInTheDocument();
    expect(within(off).getByText("Not fired yet")).toBeInTheDocument();
    const broken = screen.getByText("broken").closest("tr")!;
    expect(within(broken).getByText("Problems")).toBeInTheDocument();
    expect(within(broken).getByRole("button", { name: "Edit broken" })).toBeDisabled();
    expect(within(screen.getByText("new").closest("tr")!).getByText("weird")).toBeInTheDocument();
  });

  it("hides the edit actions from viewers", async () => {
    server.use(
      http.get(`${API}/auth/me`, () => HttpResponse.json({ enabled: true, user: "v", role: "viewer" })),
      http.get(`${API}/schedules`, () => HttpResponse.json({ schedules: [row("nightly")] })),
    );
    renderPage();
    expect(await screen.findByText("nightly")).toBeInTheDocument();
    await waitFor(() => expect(screen.queryByRole("button", { name: "New schedule" })).not.toBeInTheDocument());
    expect(screen.queryByRole("button", { name: "Edit nightly" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Delete nightly" })).not.toBeInTheDocument();
  });

  it("says when there is nothing, or when the list fails", async () => {
    server.use(http.get(`${API}/schedules`, () => HttpResponse.json({ schedules: [] })));
    const { unmount } = renderPage();
    expect(await screen.findByText("No schedules")).toBeInTheDocument();
    unmount();
    server.use(http.get(`${API}/schedules`, () => HttpResponse.json({ error: { message: "no project" } }, { status: 500 })));
    renderPage();
    expect(await screen.findByRole("alert")).toHaveTextContent("no project");
  });

  it("previews the pattern as typed and the engine's refusal of it", async () => {
    server.use(http.get(`${API}/schedules`, () => HttpResponse.json({ schedules: [] })), ...editorAnswers());
    const user = userEvent.setup();
    renderPage();
    await user.click(await screen.findByRole("button", { name: "New schedule" }));
    const dialog = screen.getByRole("dialog", { name: "New schedule" });
    expect(within(dialog).queryByLabelText("Parameters")).toBeNull();
    await within(dialog).findByRole("option", { name: "w.workflow.yaml" });
    expect(within(dialog).queryByRole("option", { name: "notes.md" })).toBeNull();
    expect(within(dialog).getByText("At 02:00")).toBeInTheDocument();
    expect(await within(dialog).findByRole("list", { name: "Next runs" })).toHaveTextContent("Thu 26 Nov 2026, 02:00");
    const cron = within(dialog).getByLabelText("Cron pattern");
    await user.clear(cron);
    await user.type(cron, "bad");
    expect(await within(dialog).findByText("Not a cron pattern yet")).toBeInTheDocument();
    expect(await within(dialog).findByText("cron: not a pattern")).toBeInTheDocument();
  });

  it("creates a schedule with the options under Advanced", async () => {
    let saved: unknown;
    let created = false;
    server.use(
      http.get(`${API}/schedules`, () => HttpResponse.json({ schedules: created ? [row("nightly")] : [] })),
      ...editorAnswers(),
      http.put(`${API}/schedules/nightly`, async ({ request }) => {
        expect(request.headers.get("If-None-Match")).toBe("*");
        saved = await request.json();
        created = true;
        return HttpResponse.json({ name: "nightly", etag: '"1"' }, { status: 201 });
      }),
    );
    const user = userEvent.setup();
    renderPage();
    await user.click(await screen.findByRole("button", { name: "New schedule" }));
    const dialog = screen.getByRole("dialog", { name: "New schedule" });
    await user.type(within(dialog).getByLabelText("Name"), "nightly");
    await within(dialog).findByRole("option", { name: "p.pipeline.yaml" });
    await user.selectOptions(within(dialog).getByLabelText("Runs"), "p.pipeline.yaml");
    await user.clear(within(dialog).getByLabelText("Cron pattern"));
    await user.type(within(dialog).getByLabelText("Cron pattern"), "@daily");
    await user.clear(within(dialog).getByLabelText("Time zone"));
    await user.click(within(dialog).getByLabelText("Enabled"));
    await user.click(within(dialog).getByRole("button", { name: "Advanced" }));
    await within(dialog).findByRole("option", { name: "prod" });
    await user.selectOptions(within(dialog).getByLabelText("Environment"), "prod");
    await user.type(within(dialog).getByLabelText("Parameters"), "N=2");
    await user.selectOptions(within(dialog).getByLabelText("While the last run goes"), "queue");
    await user.selectOptions(within(dialog).getByLabelText("Missed fires"), "skip");
    await user.type(within(dialog).getByLabelText("Timeout"), "30m");
    await user.click(within(dialog).getByRole("button", { name: "Save" }));

    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(saved).toEqual({
      path: "p.pipeline.yaml",
      cron: "@daily",
      env: "prod",
      params: { N: "2" },
      timeout: "30m",
      enabled: false,
      overlap: "queue",
      misfire: "skip",
    });
    expect(await screen.findByText("nightly")).toBeInTheDocument();
  });

  it("won't save a bad name or bad parameters, and shows the engine's refusal", async () => {
    server.use(
      http.get(`${API}/schedules`, () => HttpResponse.json({ schedules: [] })),
      ...editorAnswers(),
      http.put(`${API}/schedules/ok`, () => HttpResponse.json({ error: { message: "already exists" } }, { status: 412 })),
    );
    const user = userEvent.setup();
    renderPage();
    await user.click(await screen.findByRole("button", { name: "New schedule" }));
    const dialog = screen.getByRole("dialog");
    await within(dialog).findByRole("option", { name: "p.pipeline.yaml" });
    await user.selectOptions(within(dialog).getByLabelText("Runs"), "p.pipeline.yaml");
    await user.type(within(dialog).getByLabelText("Name"), "a.b");
    await user.click(within(dialog).getByRole("button", { name: "Save" }));
    expect(within(dialog).getByRole("alert")).toHaveTextContent("letters");

    await user.clear(within(dialog).getByLabelText("Name"));
    await user.type(within(dialog).getByLabelText("Name"), "ok");
    await user.click(within(dialog).getByRole("button", { name: "Advanced" }));
    await user.type(await within(dialog).findByLabelText("Parameters"), "oops");
    await user.click(within(dialog).getByRole("button", { name: "Save" }));
    expect(within(dialog).getByRole("alert")).toHaveTextContent("Line 1");

    await user.clear(within(dialog).getByLabelText("Parameters"));
    await user.click(within(dialog).getByRole("button", { name: "Save" }));
    expect(await within(dialog).findByText("already exists")).toBeInTheDocument();
  });
});
