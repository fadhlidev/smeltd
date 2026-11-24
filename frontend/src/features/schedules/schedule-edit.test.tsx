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

/** The saved schedule `nightly`. */
const NIGHTLY = {
  path: "p.pipeline.yaml",
  cron: "0 2 * * *",
  timezone: "Asia/Jakarta",
  env: "prod",
  params: { N: 2 },
  enabled: true,
};

/** List answer holding `nightly` (and `gone` with problems). */
function listAnswer() {
  return http.get(`${API}/schedules`, () =>
    HttpResponse.json({
      schedules: [
        { name: "nightly", ok: true, schedule: NIGHTLY, description: "At 02:00", next_runs: [], last: {} },
        { name: "gone", ok: true, schedule: NIGHTLY, next_runs: [], last: {} },
      ],
    }),
  );
}

/** Answers for the editor's pickers and preview. */
function editorAnswers() {
  return [
    http.get(`${API}/files`, () => HttpResponse.json({ files: [] })),
    http.get(`${API}/environments`, () => HttpResponse.json({ environments: [] })),
    http.post(`${API}/schedules/preview`, () => HttpResponse.json({ description: "x", next_runs: [] })),
  ];
}

describe("SchedulesPage editing", () => {
  it("edits the revision it read, keeping a removed file and env selectable", { timeout: 15_000 }, async () => {
    let put: [string | null, unknown] | null = null;
    server.use(
      listAnswer(),
      ...editorAnswers(),
      http.get(`${API}/schedules/nightly`, () =>
        HttpResponse.json({ name: "nightly", ok: true, etag: '"7"', schedule: NIGHTLY, next_runs: [], last: {}, problems: [] }),
      ),
      http.put(`${API}/schedules/nightly`, async ({ request }) => {
        put = [request.headers.get("If-Match"), await request.json()];
        return HttpResponse.json({ name: "nightly", etag: '"8"' });
      }),
    );
    const user = userEvent.setup();
    renderPage();
    await user.click(await screen.findByRole("button", { name: "Edit nightly" }));
    const dialog = await screen.findByRole("dialog", { name: "Schedule nightly" });
    expect(within(dialog).getByLabelText("Name")).toBeDisabled();
    expect(within(dialog).getByLabelText("Runs")).toHaveValue("p.pipeline.yaml");
    await user.click(within(dialog).getByRole("button", { name: "Advanced" }));
    expect(await within(dialog).findByLabelText("Environment")).toHaveValue("prod");
    expect(within(dialog).getByLabelText("Parameters")).toHaveValue("N=2");
    await user.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    // `enabled: true` is the default, so the saved file leaves it out.
    const written: Partial<typeof NIGHTLY> = { ...NIGHTLY, params: { N: "2" } as never };
    delete written.enabled;
    expect(put).toEqual(['"7"', written]);
  });

  it("can't edit a schedule whose file went bad or can't be read", async () => {
    server.use(
      listAnswer(),
      http.get(`${API}/schedules/nightly`, () =>
        HttpResponse.json({ name: "nightly", ok: false, etag: '"7"', next_runs: [], last: {}, problems: [] }),
      ),
      http.get(`${API}/schedules/gone`, () => HttpResponse.json({ error: { message: "no such schedule" } }, { status: 404 })),
    );
    const user = userEvent.setup();
    renderPage();
    await user.click(await screen.findByRole("button", { name: "Edit nightly" }));
    expect(await screen.findByText("nightly has problems; fix its file first.")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Edit gone" }));
    expect(await screen.findByText("no such schedule")).toBeInTheDocument();
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("deletes after confirming, and says when it couldn't", async () => {
    const deleted: string[] = [];
    server.use(
      listAnswer(),
      http.delete(`${API}/schedules/:name`, ({ params }) => {
        deleted.push(params.name as string);
        return params.name === "gone"
          ? HttpResponse.json({ error: { message: "locked" } }, { status: 500 })
          : new HttpResponse(null, { status: 204 });
      }),
    );
    const user = userEvent.setup();
    renderPage();
    await user.click(await screen.findByRole("button", { name: "Delete nightly" }));
    await user.click(within(screen.getByRole("alertdialog")).getByRole("button", { name: "Cancel" }));
    expect(deleted).toEqual([]);
    await user.click(screen.getByRole("button", { name: "Delete nightly" }));
    expect(screen.getByRole("alertdialog", { name: "Delete nightly?" })).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Delete" }));
    expect(await screen.findByText("Deleted nightly")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Delete gone" }));
    await user.click(screen.getByRole("button", { name: "Delete" }));
    expect(await screen.findByText("locked")).toBeInTheDocument();
    expect(deleted).toEqual(["nightly", "gone"]);
  });
});
