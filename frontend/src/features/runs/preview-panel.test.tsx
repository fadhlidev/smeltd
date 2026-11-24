import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { fakeLayout } from "@/test/layout";
import { renderWithQuery } from "@/test/query";

import { usePanelStore } from "./panel-store";
import { PREVIEW_LIMIT } from "./preview";
import { RunPanel } from "./run-panel";
import { useRunStore } from "./run-store";

startMswServer();
fakeLayout();
beforeEach(() => {
  useRunStore.setState({ settings: {}, lastRun: {} });
  usePanelStore.setState({ open: true, tab: "preview", previews: {} });
});

const PATH = "p.pipeline.yaml";
const TEXT = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: []\n";

/** An answer from `node`, with overrides. */
const answer = (node: string, extra: object = {}) => ({
  node,
  columns: [
    { name: "id", type: "Int64", nullable: false },
    { name: "name", type: "Utf8", nullable: true },
  ],
  records: [
    { id: 1, name: "a" },
    { id: 2, name: null },
  ],
  complete: true,
  cancelled: false,
  steps: [],
  ...extra,
});

/** Serves `POST /preview` with `reply`, recording bodies. */
function servePreview(reply: (body: { node: string }) => Response) {
  const asked: unknown[] = [];
  server.use(
    http.post(`${API}/preview`, async ({ request }) => {
      const body = (await request.json()) as { node: string };
      asked.push(body);
      return reply(body);
    }),
  );
  return asked;
}

describe("PreviewPanel", () => {
  it("previews the chosen step with the text on screen and shows its records", async () => {
    const asked = servePreview((b) => HttpResponse.json(answer(b.node)));
    renderWithQuery(<RunPanel path={PATH} text={TEXT} steps={["gen", "log"]} />);
    expect(screen.getByText("Pick a step and preview its first records.")).toBeTruthy();
    await userEvent.selectOptions(screen.getByLabelText("Step"), "log");
    await userEvent.click(screen.getByLabelText("Rejected records"));
    await userEvent.click(screen.getByRole("button", { name: "Preview" }));
    const grid = await screen.findByRole("table", { name: "Preview of log" });
    expect(within(grid).getAllByRole("columnheader").map((h) => h.textContent)).toEqual(["idInt64", "nameUtf8"]);
    expect(within(grid).getAllByRole("cell").map((c) => c.textContent)).toEqual(["1", "a", "2", "null"]);
    expect(screen.getByText("2 rejected records from log")).toBeTruthy();
    expect(asked).toEqual([{ path: PATH, definition: TEXT, env: null, params: {}, node: "log", errors: true, limit: PREVIEW_LIMIT }]);
  });

  it("says when more records follow, none came, or the step failed", async () => {
    servePreview((b) =>
      HttpResponse.json(
        b.node === "a"
          ? answer("a", { complete: false })
          : b.node === "b"
            ? answer("b", { records: [] })
            : answer("c", { records: [], error: { severity: "error", code: "E", summary: "bad input" } }),
      ),
    );
    renderWithQuery(<RunPanel path={PATH} text={TEXT} steps={["a", "b", "c"]} />);
    const preview = screen.getByRole("button", { name: "Preview" });
    await userEvent.click(preview);
    expect(await screen.findByText("2+ records from a")).toBeTruthy();
    await userEvent.selectOptions(screen.getByLabelText("Step"), "b");
    await userEvent.click(preview);
    expect(await screen.findByText("No records from b.")).toBeTruthy();
    await userEvent.selectOptions(screen.getByLabelText("Step"), "c");
    await userEvent.click(preview);
    expect(await screen.findByText("c: bad input")).toBeTruthy();
  });

  it("explains a refused preview and a stopped one", async () => {
    servePreview((b) =>
      b.node === "a" ? HttpResponse.json({ error: { code: "invalid", message: "no such node" } }, { status: 422 }) : HttpResponse.json(answer("b", { cancelled: true })),
    );
    renderWithQuery(<RunPanel path={PATH} text={TEXT} steps={["a", "b"]} />);
    await userEvent.click(screen.getByRole("button", { name: "Preview" }));
    expect(await screen.findByText("Couldn't preview: no such node")).toBeTruthy();
    await userEvent.selectOptions(screen.getByLabelText("Step"), "b");
    await userEvent.click(screen.getByRole("button", { name: "Preview" }));
    expect(await screen.findByText("The preview was stopped.")).toBeTruthy();
  });

  it("asks for required parameters before previewing", async () => {
    const asked = servePreview((b) => HttpResponse.json(answer(b.node)));
    const text = TEXT.replace("nodes", "params:\n  N: { type: integer, required: true }\nnodes");
    renderWithQuery(<RunPanel path={PATH} text={text} steps={["a"]} />);
    await userEvent.click(screen.getByRole("button", { name: "Preview" }));
    expect(screen.getByText("Set N in the run settings first.")).toBeTruthy();
    await waitFor(() => expect(asked).toEqual([]));
  });
});
