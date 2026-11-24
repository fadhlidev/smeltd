import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import type { RunDetail } from "./api";
import { usePanelStore } from "./panel-store";
import { RunControls, statusDetail } from "./run-controls";
import { useRunStore } from "./run-store";

startMswServer();
beforeEach(() => {
  useRunStore.setState({ settings: {}, lastRun: {}, breakpoints: {} });
  usePanelStore.setState({ open: false, tab: "logs", previews: {} });
});

/** A pipeline declaring `params` (YAML lines under `params:`). */
const text = (params = "") =>
  `apiVersion: smeltd/v1\nkind: Pipeline\nname: p\n${params ? `params:\n${params}` : ""}nodes: []\n`;

/** A run detail in `status`, with overrides. */
const detail = (status: string, extra: Partial<RunDetail> = {}): RunDetail => ({
  run_id: "r1",
  status,
  name: "p",
  kind: "pipeline",
  started_at: "t",
  params: {},
  steps: [],
  ...extra,
});

/**
 * Serves the run API: `POST /runs` records bodies and starts `r1`, whose
 * `GET` answers the statuses in turn (the last one repeats), and cancel
 * records the call. Environments are `dev` and `prod`.
 */
function serveRuns(statuses: RunDetail[]) {
  const started: unknown[] = [];
  const cancels: string[] = [];
  const resumes: string[] = [];
  let read = 0;
  server.use(
    http.post(`${API}/runs`, async ({ request }) => {
      started.push(await request.json());
      return HttpResponse.json({ run_id: "r1", status: "running", name: "p", kind: "pipeline", started_at: "t" }, { status: 202 });
    }),
    http.get(`${API}/runs/r1`, () => HttpResponse.json(statuses[Math.min(read++, statuses.length - 1)])),
    http.post(`${API}/runs/r1/cancel`, () => {
      cancels.push("r1");
      return HttpResponse.json(detail("cancelling"), { status: 202 });
    }),
    http.post(`${API}/runs/r1/resume`, () => {
      resumes.push("r1");
      return HttpResponse.json(detail("running"), { status: 202 });
    }),
    http.get(`${API}/environments`, () => HttpResponse.json({ environments: ["dev", "prod"] })),
    // No public API URL: the run is polled.
    http.get("/api/config", () => HttpResponse.json({ public_api_url: null })),
  );
  return { started, cancels, resumes };
}

describe("RunControls", () => {
  it("runs what is on screen under the file's path and shows how it ended", async () => {
    const { started } = serveRuns([detail("running"), detail("succeeded", { duration_ms: 1500 })]);
    renderWithQuery(<RunControls path="f/a.pipeline.yaml" text={text()} blocked={null} />);
    await userEvent.click(screen.getByRole("button", { name: "Run" }));
    await waitFor(() => expect(started).toEqual([{ path: "f/a.pipeline.yaml", definition: text(), env: null, params: {} }]));
    expect(await screen.findByRole("status", { name: "Succeeded: 1.5 s" }, { timeout: 3000 })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Run" })).toBeEnabled();
  });

  it("offers Stop while the run is live, and sends the cancel", async () => {
    const { cancels } = serveRuns([detail("running")]);
    renderWithQuery(<RunControls path="a.pipeline.yaml" text={text()} blocked={null} />);
    await userEvent.click(screen.getByRole("button", { name: "Run" }));
    await userEvent.click(await screen.findByRole("button", { name: "Stop" }));
    await waitFor(() => expect(cancels).toEqual(["r1"]));
    expect(screen.getByRole("status", { name: "Running" })).toBeInTheDocument();
  });

  it("sends the breakpoints, opens the pause when one holds the run, and resumes it", async () => {
    const pause = { step: "gen", matched: 1, columns: [], records: [] };
    const { started, resumes } = serveRuns([detail("paused", { paused: pause })]);
    const bp = { step: "gen", condition: { field: "n", op: "gt" as const, value: 1 } };
    renderWithQuery(<RunControls path="a.pipeline.yaml" text={text()} blocked={null} breakpoints={[bp]} />);
    await userEvent.click(screen.getByRole("button", { name: "Run" }));
    await waitFor(() => expect(started).toEqual([expect.objectContaining({ breakpoints: [bp] })]));
    expect(await screen.findByRole("status", { name: "Paused: at gen" }, { timeout: 3000 })).toBeInTheDocument();
    expect(usePanelStore.getState()).toMatchObject({ open: true, tab: "paused" });
    await userEvent.click(screen.getByRole("button", { name: "Resume" }));
    await waitFor(() => expect(resumes).toEqual(["r1"]));
  });

  it("says why a resume failed", async () => {
    serveRuns([detail("paused", { paused: { step: "gen", matched: 1, columns: [], records: [] } })]);
    server.use(http.post(`${API}/runs/r1/resume`, () => HttpResponse.json({ error: { message: "Run \"r1\" isn't paused." } }, { status: 409 })));
    renderWithQuery(<RunControls path="a.pipeline.yaml" text={text()} blocked={null} />);
    await userEvent.click(screen.getByRole("button", { name: "Run" }));
    await userEvent.click(await screen.findByRole("button", { name: "Resume" }, { timeout: 3000 }));
    expect(await screen.findByText("Couldn't resume: Run \"r1\" isn't paused.")).toBeInTheDocument();
  });

  it("disables Run with the reason while the definition has an error", () => {
    renderWithQuery(<RunControls path="a.pipeline.yaml" text={text()} blocked="Unknown node type." />);
    const run = screen.getByRole("button", { name: "Run" });
    expect(run).toBeDisabled();
    expect(run).toHaveAttribute("title", "Unknown node type.");
  });

  it("asks for a required value first, then runs with the chosen environment and remembers both", async () => {
    const { started } = serveRuns([detail("succeeded")]);
    const src = text("  DAY: { type: date, required: true, description: Business day }\n  N: 5\n");
    renderWithQuery(<RunControls path="a.pipeline.yaml" text={src} blocked={null} />);
    await userEvent.click(screen.getByRole("button", { name: "Run" }));
    const dialog = await screen.findByRole("dialog", { name: "Run" });
    expect(started).toEqual([]);
    expect(screen.getByText("Business day")).toBeInTheDocument();
    expect(screen.getByLabelText(/^Nstring/)).toHaveAttribute("placeholder", "5");
    const submit = screen.getAllByRole("button", { name: "Run" }).find((b) => dialog.contains(b))!;
    expect(submit).toBeDisabled();
    await userEvent.type(screen.getByLabelText(/^DAYdate/), "2026-11-24");
    await userEvent.selectOptions(await screen.findByLabelText("Environment"), await screen.findByRole("option", { name: "prod" }));
    await userEvent.click(submit);
    await waitFor(() =>
      expect(started).toEqual([{ path: "a.pipeline.yaml", definition: src, env: "prod", params: { DAY: "2026-11-24" } }]),
    );
    expect(useRunStore.getState().settings["a.pipeline.yaml"]).toEqual({ env: "prod", params: { DAY: "2026-11-24" } });
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  });

  it("opens the settings from the gear and keeps the last choice listed", async () => {
    serveRuns([detail("succeeded")]);
    useRunStore.setState({ settings: { "a.pipeline.yaml": { env: "old", params: {} } }, lastRun: {} });
    renderWithQuery(<RunControls path="a.pipeline.yaml" text={text()} blocked={null} />);
    await userEvent.click(screen.getByRole("button", { name: "Run settings" }));
    expect(await screen.findByLabelText("Environment")).toHaveValue("old");
    expect(await screen.findByRole("option", { name: "dev" })).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  });

  it("says why a run couldn't start", async () => {
    server.use(http.post(`${API}/runs`, () => HttpResponse.json({ error: { message: "env/x.yaml doesn't exist." } }, { status: 404 })));
    renderWithQuery(<RunControls path="a.pipeline.yaml" text={text()} blocked={null} />);
    await userEvent.click(screen.getByRole("button", { name: "Run" }));
    expect(await screen.findByText("Couldn't run: env/x.yaml doesn't exist.")).toBeInTheDocument();
  });
});

describe("statusDetail", () => {
  it("names where a run is paused, the run error, else the failed step, else the duration", () => {
    expect(statusDetail(detail("paused", { paused: { step: "gen", matched: 1, columns: [], records: [] } }))).toBe("at gen");
    expect(statusDetail(detail("paused"))).toBeNull();
    expect(statusDetail(detail("error", { error: "Can't read env." }))).toBe("Can't read env.");
    const step = { id: "log", type: "t", status: "failed" as const, duration_ms: 1, records_in: 0, records_out: 0, records_error: 0, records_per_sec: 0 };
    expect(statusDetail(detail("failed", { steps: [{ ...step, error: { severity: "error", summary: "boom" } }] }))).toBe("log: boom");
    expect(statusDetail(detail("failed", { steps: [step] }))).toBe("log failed");
    expect(statusDetail(detail("succeeded", { duration_ms: 20 }))).toBe("20 ms");
    expect(statusDetail(detail("running"))).toBeNull();
  });
});
