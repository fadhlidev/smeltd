import { useQuery } from "@tanstack/react-query";
import { fireEvent, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeAll, beforeEach, describe, expect, it } from "vitest";

import { usePanelStore, useRunStore } from "@/features/runs";
import { fileQuery } from "@/lib/smeltd/files";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery, testClient } from "@/test/query";

import { DefinitionEditor } from "./definition-editor";
import { mockCanvasLayout, PIPELINE, serveCatalog } from "./test-utils";

startMswServer();
beforeAll(mockCanvasLayout);
beforeEach(() => {
  useRunStore.setState({ settings: {}, lastRun: {}, breakpoints: {} });
  usePanelStore.setState({ open: false, tab: "logs", previews: {} });
});

/** The editor of `path` fed from the file query, as the file view feeds it. */
function FromQuery({ path }: { path: string }) {
  const { data } = useQuery({ ...fileQuery(path), staleTime: Infinity });
  return data ? <DefinitionEditor path={path} file={data} /> : null;
}

/** Renders the editor of `path` holding `content`. */
function open(content: string, path = "p.pipeline.yaml") {
  serveCatalog();
  const client = testClient();
  client.setQueryData(fileQuery(path).queryKey, { content, etag: '"e1"' });
  return renderWithQuery(<FromQuery path={path} />, client);
}

/** Right-clicks the step drawn as `name` (on its box, inside the canvas's wrapper). */
async function rightClick(name: string, id: string) {
  const step = await screen.findByRole("group", { name });
  fireEvent.contextMenu(within(step).getByText(id, { exact: true }));
}

/** Records `POST /preview` bodies, answering an empty preview of the asked node. */
function servePreview() {
  const asked: { node: string; errors: boolean; definition: string }[] = [];
  server.use(
    http.post(`${API}/preview`, async ({ request }) => {
      const body = (await request.json()) as (typeof asked)[number];
      asked.push(body);
      return HttpResponse.json({ node: body.node, columns: [], records: [], complete: true, cancelled: false, steps: [] });
    }),
  );
  return asked;
}

describe("step context menu", () => {
  it("previews a step's records or rejects in the run panel", async () => {
    const asked = servePreview();
    open(PIPELINE);
    await rightClick("gen (generate_rows)", "gen");
    await userEvent.click(await screen.findByRole("menuitem", { name: "Preview records" }));
    expect(await screen.findByText("No records from gen.")).toBeInTheDocument();
    expect(screen.getByRole("tab", { name: "Preview" }).getAttribute("aria-selected")).toBe("true");
    expect(asked).toEqual([expect.objectContaining({ node: "gen", errors: false, definition: expect.stringContaining("id: gen") })]);

    await rightClick("log (log_rows)", "log");
    await userEvent.click(await screen.findByRole("menuitem", { name: "Preview rejected records" }));
    expect(await screen.findByText("No rejected records from log.")).toBeInTheDocument();
    expect(asked.at(-1)).toMatchObject({ node: "log", errors: true });
  });

  it("says which parameter to set first instead of previewing", async () => {
    const asked = servePreview();
    open(PIPELINE.replace("# the nodes", "params:\n  N: { type: integer, required: true }"));
    await rightClick("gen (generate_rows)", "gen");
    await userEvent.click(await screen.findByRole("menuitem", { name: "Preview records" }));
    expect(await screen.findByText("Set N in the run settings first.")).toBeInTheDocument();
    expect(usePanelStore.getState().open).toBe(false);
    await waitFor(() => expect(asked).toEqual([]));
  });

  it("adds a breakpoint from the menu, marks the step, and sends it with the next run", async () => {
    const started: unknown[] = [];
    server.use(
      http.post(`${API}/runs`, async ({ request }) => {
        started.push(await request.json());
        return HttpResponse.json({ run_id: "r1", status: "running", name: "p", kind: "pipeline", started_at: "t" }, { status: 202 });
      }),
      http.get(`${API}/runs/r1`, () => HttpResponse.json({ run_id: "r1", status: "succeeded", name: "p", kind: "pipeline", started_at: "t", steps: [] })),
      http.get("/api/config", () => HttpResponse.json({ public_api_url: null })),
    );
    open(PIPELINE);
    await rightClick("gen (generate_rows)", "gen");
    await userEvent.click(await screen.findByRole("menuitem", { name: "Add breakpoint…" }));
    await userEvent.type(await screen.findByLabelText("Field"), "n");
    await userEvent.selectOptions(screen.getByLabelText("Test"), "ge");
    await userEvent.type(screen.getByLabelText("Value"), "2");
    await userEvent.click(screen.getByRole("button", { name: "Set breakpoint" }));
    expect(await screen.findByRole("img", { name: "Breakpoint on gen: n ≥ 2" })).toBeInTheDocument();
    await rightClick("gen (generate_rows)", "gen");
    expect(await screen.findByRole("menuitem", { name: "Edit breakpoint…" })).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    await userEvent.click(screen.getByRole("button", { name: "Run" }));
    await waitFor(() =>
      expect(started).toEqual([expect.objectContaining({ breakpoints: [{ step: "gen", condition: { field: "n", op: "ge", value: 2 } }] })]),
    );
  });

  it("offers no menu on a workflow's tasks", async () => {
    const flow = "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - id: a\n    type: run_pipeline\n";
    open(flow, "w.workflow.yaml");
    await rightClick("a (run_pipeline)", "a");
    expect(screen.queryByRole("menuitem")).toBeNull();
  });
});
