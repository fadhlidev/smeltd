import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it } from "vitest";

import { smeltdKeys } from "@/lib/smeltd/query-keys";
import { API, server, startMswServer } from "@/test/msw";
import { fakeLayout } from "@/test/layout";
import { renderWithQuery, testClient } from "@/test/query";

import type { RunDetail } from "./api";
import { EMPTY_LIVE, type LogLine } from "./live";
import { usePanelStore } from "./panel-store";
import { PausedPanel } from "./paused-panel";
import { RunPanel, RunPanelToggle } from "./run-panel";
import { useRunStore } from "./run-store";

startMswServer();
fakeLayout();
beforeEach(() => {
  useRunStore.setState({ settings: {}, lastRun: {}, breakpoints: {} });
  usePanelStore.setState({ open: true, tab: "logs", previews: {} });
});

const PATH = "p.pipeline.yaml";
const TEXT = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: []\n";

/** A log line. */
const line = (level: string, step: string | undefined, message: string): LogLine => ({ time: "t", level, message, step });

/** A run detail of `r1` in `status`. */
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

/** The record rows of grid `name` as their cell texts. */
function rows(name: string): string[][] {
  return within(screen.getByRole("table", { name }))
    .getAllByRole("row")
    .slice(1)
    .map((r) => within(r).getAllByRole("cell").map((c) => c.textContent ?? ""));
}

describe("RunPanelToggle", () => {
  it("opens and closes the panel", async () => {
    usePanelStore.setState({ open: false });
    renderWithQuery(<RunPanelToggle />);
    const button = screen.getByRole("button", { name: "Output" });
    expect(button.getAttribute("aria-pressed")).toBe("false");
    await userEvent.click(button);
    expect(usePanelStore.getState().open).toBe(true);
    expect(button.getAttribute("aria-pressed")).toBe("true");
  });
});

describe("RunPanel", () => {
  it("renders nothing while closed", () => {
    usePanelStore.setState({ open: false });
    renderWithQuery(<RunPanel path={PATH} text={TEXT} steps={["a"]} />);
    expect(screen.queryByRole("region", { name: "Run output" })).toBeNull();
  });

  it("asks for a run before there is a log, and has no preview for a workflow", () => {
    usePanelStore.setState({ tab: "preview" });
    renderWithQuery(<RunPanel path={PATH} text={TEXT} steps={null} />);
    expect(screen.getByText("Run the file to see its log here.")).toBeTruthy();
    expect(screen.queryByRole("tab", { name: "Preview" })).toBeNull();
  });

  it("shows the live log while running, filtered by level and step", async () => {
    useRunStore.setState({ lastRun: { [PATH]: "r1" } });
    const client = testClient();
    client.setQueryData(smeltdKeys.run("r1"), detail("running"));
    client.setQueryData(smeltdKeys.runLive("r1"), {
      ...EMPTY_LIVE,
      missed: 2,
      logs: [line("INFO", "a", "hello"), line("ERROR", "b", "boom"), line("DEBUG", undefined, "noise")],
    });
    renderWithQuery(<RunPanel path={PATH} text={TEXT} steps={["a", "b"]} />, client);
    expect(rows("Run log")).toEqual([
      ["t", "INFO", "a", "hello"],
      ["t", "ERROR", "b", "boom"],
      ["t", "DEBUG", "null", "noise"],
    ]);
    expect(screen.getByText("2 events missed")).toBeTruthy();
    await userEvent.selectOptions(screen.getByLabelText("Level"), "INFO");
    expect(screen.getByText("2 of 3 lines")).toBeTruthy();
    await userEvent.selectOptions(screen.getByLabelText("Step"), "b");
    expect(rows("Run log")).toEqual([["t", "ERROR", "b", "boom"]]);
  });

  it("reads the stored log once the run ended", async () => {
    useRunStore.setState({ lastRun: { [PATH]: "r1" } });
    server.use(http.get(`${API}/runs/r1/logs`, () => HttpResponse.json([line("WARN", "a", "stored")])));
    const client = testClient();
    client.setQueryData(smeltdKeys.run("r1"), detail("succeeded"));
    renderWithQuery(<RunPanel path={PATH} text={TEXT} steps={["a"]} />, client);
    await waitFor(() => expect(rows("Run log")).toEqual([["t", "WARN", "a", "stored"]]));
  });

  it("shows what paused the run, with Resume, and falls back to the log once it goes on", async () => {
    useRunStore.setState({ lastRun: { [PATH]: "r1" } });
    usePanelStore.setState({ tab: "paused" });
    const resumes: string[] = [];
    server.use(
      http.post(`${API}/runs/r1/resume`, () => {
        resumes.push("r1");
        return HttpResponse.json(detail("running"), { status: 202 });
      }),
      http.get(`${API}/runs/r1`, () => HttpResponse.json(detail("running"))),
    );
    const client = testClient();
    const pause = { step: "a", port: "yes", matched: 3, columns: [{ name: "n", type: "Int64", nullable: false }], records: JSON.parse('[{ "n": 7 }]') as never[] };
    client.setQueryData(smeltdKeys.run("r1"), detail("paused", { paused: pause }));
    renderWithQuery(<RunPanel path={PATH} text={TEXT} steps={["a"]} />, client);
    expect(screen.getByRole("tab", { name: "Paused" }).getAttribute("aria-selected")).toBe("true");
    expect(screen.getByText(/Paused at a \(yes\): 3 matching records, first 1 shown/)).toBeTruthy();
    expect(rows("Records at a")).toEqual([["7"]]);
    await userEvent.click(screen.getByRole("button", { name: "Resume" }));
    await waitFor(() => expect(resumes).toEqual(["r1"]));
    await waitFor(() => expect(screen.queryByRole("tab", { name: "Paused" })).toBeNull());
    expect(screen.getByRole("tab", { name: "Log" }).getAttribute("aria-selected")).toBe("true");
  });

  it("says when the run isn't paused", () => {
    renderWithQuery(<PausedPanel runId={undefined} />);
    expect(screen.getByText("The run isn't paused.")).toBeTruthy();
  });
});
