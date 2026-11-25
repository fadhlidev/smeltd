import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { EMPTY_LIVE, type RunDetail } from "@/features/runs";
import { fakeLayout } from "@/test/layout";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import { NO_FILTER } from "./history";
import { RunSteps, stepRows } from "./run-steps";
import { askedRows, RunView } from "./run-view";

const push = vi.fn();
vi.mock("next/navigation", () => ({ useRouter: () => ({ push }) }));

startMswServer();
fakeLayout();
beforeEach(() => push.mockClear());

/** Run `r1` of `p.pipeline.yaml` in `status`, with overrides. */
function detail(status: string, extra: Partial<RunDetail> = {}): RunDetail {
  return {
    run_id: "r1",
    status,
    name: "p",
    kind: "pipeline",
    path: "p.pipeline.yaml",
    started_at: "2026-11-25T01:00:00Z",
    params: {},
    steps: [],
    ...extra,
  };
}

/** A step report of `id`. */
function report(id: string, extra: Partial<RunDetail["steps"][number]> = {}): RunDetail["steps"][number] {
  return { id, type: "t", status: "succeeded", duration_ms: 1200, records_in: 1000, records_out: 2000, records_error: 0, records_per_sec: 3, ...extra };
}

/** Answers for run `r1` as `run`, without an events socket. */
function answers(run: RunDetail) {
  server.use(
    http.get("/api/config", () => HttpResponse.json({ public_api_url: null })),
    http.get(`${API}/runs/r1`, () => HttpResponse.json(run)),
    http.get(`${API}/runs/r1/logs`, () => HttpResponse.json([{ time: "t", level: "INFO", message: "hello", step: "a" }])),
    http.get(`${API}/runs/r1/definition`, () => new HttpResponse("name: p\n", { headers: { "content-type": "text/yaml" } })),
  );
}

describe("askedRows", () => {
  it("lists only what was set", () => {
    const rows = askedRows(detail("succeeded", { path: null }));
    expect(rows.map(([l]) => l)).toEqual(["Run id", "Kind", "File", "Started by", "Started"]);
    expect(rows[2][1]).toBe("Unsaved definition");
    expect(rows[3][1]).toBe("By hand");
  });

  it("adds the environment, timeout, rerun and every value", () => {
    const rows = new Map(
      askedRows(
        detail("failed", {
          finished_at: "2026-11-25T01:00:05Z",
          schedule: "nightly",
          env: "prod",
          timeout: "5m",
          rerun_of: "r0",
          labels: ["gpu", "eu"],
          worker: "w1",
          params: { N: "3", flags: { a: 1 } } as unknown as RunDetail["params"],
        }),
      ),
    );
    expect(rows.get("Started by")).toBe("Schedule nightly");
    expect(rows.get("Environment")).toBe("prod");
    expect(rows.get("Timeout")).toBe("5m");
    expect(rows.get("Rerun of")).toBe("r0");
    expect(rows.get("Labels")).toBe("gpu, eu");
    expect(rows.get("Worker")).toBe("w1");
    expect(rows.get("${N}")).toBe("3");
    expect(rows.get("${flags}")).toBe('{"a":1}');
    expect(rows.has("Finished")).toBe(true);
  });
});

describe("stepRows / RunSteps", () => {
  it("takes the counts, time and error from the reports once ended", () => {
    const run = detail("failed", { steps: [report("a"), report("b", { status: "failed", error: { severity: "error", summary: "boom" } })] });
    expect(stepRows(run, EMPTY_LIVE)).toMatchObject([
      { id: "a", status: "succeeded", duration_ms: 1200, error: null },
      { id: "b", status: "failed", error: "boom" },
    ]);
  });

  it("shows live steps without a time yet", () => {
    const live = { ...EMPTY_LIVE, steps: { a: { node: "a", status: "running", records_in: 5, records_out: 4, records_error: 0, records_per_sec: 9 } } };
    expect(stepRows(detail("running"), live as never)).toMatchObject([{ id: "a", status: "running", records_in: 5, duration_ms: null }]);
  });

  it("renders a row per step and says so before any started", () => {
    const { rerender } = renderWithQuery(<RunSteps run={detail("running")} live={EMPTY_LIVE} />);
    expect(screen.getByText("No step has started yet.")).toBeInTheDocument();
    rerender(<RunSteps run={detail("succeeded", { steps: [report("a")] })} live={EMPTY_LIVE} />);
    const row = screen.getAllByRole("row")[1];
    expect(within(row).getByText("1,000")).toBeInTheDocument();
    expect(within(row).getByText("2,000")).toBeInTheDocument();
    expect(within(row).getByText("1.2 s")).toBeInTheDocument();
    expect(within(row).getByText("Succeeded")).toBeInTheDocument();
  });
});

describe("RunView", () => {
  it("shows an ended run's steps, log, definition and inputs, and reruns it", async () => {
    answers(detail("succeeded", { steps: [report("a")], rerun_of: "r0" }));
    let reran = false;
    server.use(
      http.post(`${API}/runs/r1/rerun`, () => {
        reran = true;
        return HttpResponse.json({ run_id: "r2", status: "running", name: "p", kind: "pipeline", started_at: "t" }, { status: 202 });
      }),
    );
    renderWithQuery(<RunView runId="r1" filter={{ ...NO_FILTER, status: "failed" }} />);

    expect(await screen.findByRole("heading", { name: "p" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: /All runs/ })).toHaveAttribute("href", "/runs?status=failed");
    expect(await screen.findByRole("table", { name: "Steps" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /Stop/ })).not.toBeInTheDocument();

    await userEvent.click(screen.getByRole("tab", { name: "Log" }));
    expect(await screen.findByText("hello")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("tab", { name: "Definition" }));
    await waitFor(() => expect(document.querySelector(".cm-content")?.textContent).toBe("name: p"));
    await userEvent.click(screen.getByRole("tab", { name: "Asked with" }));
    expect(screen.getByText("Rerun of")).toBeInTheDocument();
    expect(screen.getByText("r0")).toBeInTheDocument();

    await userEvent.click(screen.getByRole("button", { name: /Rerun/ }));
    await waitFor(() => expect(push).toHaveBeenCalledWith("/runs?status=failed&run=r2"));
    expect(reran).toBe(true);
  });

  it("stops a run that is still going", async () => {
    answers(detail("running"));
    let stopped = false;
    server.use(
      http.post(`${API}/runs/r1/cancel`, () => {
        stopped = true;
        return new HttpResponse(null, { status: 202 });
      }),
    );
    renderWithQuery(<RunView runId="r1" filter={NO_FILTER} />);

    await userEvent.click(await screen.findByRole("button", { name: /Stop/ }));
    await waitFor(() => expect(stopped).toBe(true));
    expect(screen.queryByRole("button", { name: /Rerun/ })).not.toBeInTheDocument();
    expect(screen.getByText("No step has started yet.")).toBeInTheDocument();
  });

  it("says why a rerun couldn't start", async () => {
    answers(detail("failed"));
    server.use(
      http.post(`${API}/runs/r1/rerun`, () =>
        HttpResponse.json({ error: { message: "neither text nor file is there" } }, { status: 409 }),
      ),
    );
    renderWithQuery(<RunView runId="r1" filter={NO_FILTER} />);

    await userEvent.click(await screen.findByRole("button", { name: /Rerun/ }));
    expect(await screen.findByText(/Couldn't run again: neither text nor file is there/)).toBeInTheDocument();
    expect(push).not.toHaveBeenCalled();
  });

  it("says when the definition wasn't kept", async () => {
    answers(detail("succeeded"));
    server.use(http.get(`${API}/runs/r1/definition`, () => HttpResponse.json({ error: { message: "gone" } }, { status: 404 })));
    renderWithQuery(<RunView runId="r1" filter={NO_FILTER} />);

    await userEvent.click(await screen.findByRole("tab", { name: "Definition" }));
    expect(await screen.findByText("The definition this run ran wasn't kept.")).toBeInTheDocument();
  });

  it("shows why the run couldn't be read", async () => {
    server.use(
      http.get("/api/config", () => HttpResponse.json({ public_api_url: null })),
      http.get(`${API}/runs/r1`, () => HttpResponse.json({ error: { message: "no run r1" } }, { status: 404 })),
    );
    renderWithQuery(<RunView runId="r1" filter={NO_FILTER} />);
    expect(await screen.findByRole("alert")).toHaveTextContent("no run r1");
  });
});
