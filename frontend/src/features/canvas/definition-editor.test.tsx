import { useQuery } from "@tanstack/react-query";
import { createEvent, fireEvent, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeAll, describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { fileQuery } from "@/lib/smeltd/files";
import { renderWithQuery, testClient } from "@/test/query";

import { DefinitionEditor, isDefinitionPath } from "./definition-editor";
import { mockCanvasLayout, PIPELINE, serveCatalog } from "./test-utils";

startMswServer();
beforeAll(mockCanvasLayout);

/** The editor fed from the file query, as the file view feeds it. */
function FromQuery() {
  // Never refetched: the tests set what the file holds.
  const { data } = useQuery({ ...fileQuery("p.pipeline.yaml"), staleTime: Infinity });
  return data ? <DefinitionEditor path="p.pipeline.yaml" file={data} /> : null;
}

/** Renders the editor for `p.pipeline.yaml` holding `content`, with the file already cached. */
function open(content = PIPELINE, etag: string | null = '"e1"') {
  serveCatalog();
  const client = testClient();
  client.setQueryData(fileQuery("p.pipeline.yaml").queryKey, { content, etag });
  return renderWithQuery(<FromQuery />, client);
}

/** Fires a drop of `dataTransfer` on `el` at screen point (10, 10). */
function drop(el: Element, dataTransfer: unknown) {
  const ev = createEvent.drop(el, { dataTransfer });
  Object.defineProperties(ev, { clientX: { value: 10 }, clientY: { value: 10 } });
  fireEvent(el, ev);
}

/** Answers PUT /files/p.pipeline.yaml with `status`, recording bodies and If-Match headers. */
function serveSave(status = 200) {
  const seen: { body: string; ifMatch: string | null }[] = [];
  server.use(
    http.put(`${API}/files/p.pipeline.yaml`, async ({ request }) => {
      seen.push({ body: await request.text(), ifMatch: request.headers.get("if-match") });
      return status === 200
        ? HttpResponse.json({ path: "p.pipeline.yaml", etag: `"e${seen.length + 1}"`, size: 1 })
        : HttpResponse.json({ error: { code: "x", message: "changed" } }, { status });
    }),
  );
  return seen;
}

describe("isDefinitionPath", () => {
  it("knows definitions by their name", () => {
    expect(isDefinitionPath("a/b.pipeline.yaml")).toBe(true);
    expect(isDefinitionPath("b.workflow.yaml")).toBe(true);
    expect(isDefinitionPath("smeltd.yaml")).toBe(false);
    expect(isDefinitionPath(".pipeline.yaml")).toBe(false);
    expect(isDefinitionPath("a/.workflow.yaml")).toBe(false);
  });
});

describe("DefinitionEditor", () => {
  it("says why a file can't be drawn", () => {
    open("kind: Other\n");
    expect(screen.getByRole("alert")).toHaveTextContent("isn't a Pipeline or Workflow");
  });

  it("draws the steps and the link, with the palette of nodes", async () => {
    const { container } = open();
    expect(await screen.findByRole("group", { name: "gen (generate_rows)" })).toBeInTheDocument();
    expect(screen.getByRole("group", { name: "log (log_rows)" })).toBeInTheDocument();
    await waitFor(() => expect(container.querySelectorAll(".react-flow__edge")).toHaveLength(1));
    const palette = screen.getByRole("navigation", { name: "Palette of nodes" });
    expect(await within(palette).findByRole("button", { name: "Filter Rows" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Save/ })).toBeDisabled();
  });

  it("shows copies as a badge and styles error links, with a failure output on every step", async () => {
    const styled = PIPELINE.replace("rows: 3", "rows: 3\n    copies: 4").replace("{ from: gen, to: log }", "{ from: gen, to: log, kind: error }");
    const { container } = open(styled);
    const gen = await screen.findByRole("group", { name: "gen (generate_rows)" });
    expect(within(gen).getByText("x4")).toHaveAttribute("title", "4 copies run side by side");
    expect(within(screen.getByRole("group", { name: "log (log_rows)" })).queryByText(/^x\d/)).not.toBeInTheDocument();
    expect(within(gen).getByLabelText("gen error")).toHaveClass("smeltd-handle-error");
    await waitFor(() => expect(container.querySelector(".react-flow__edge.smeltd-link-error")).not.toBeNull());
    expect(container.querySelector(".react-flow__edge")).toHaveTextContent("✕ error");
  });

  it("badges each step with the engine's problems, and clears them once fixed", async () => {
    open();
    server.use(
      http.post(`${API}/validate`, async ({ request }) => {
        const text = await request.text();
        const issues = text.includes("filter_rows")
          ? []
          : [
              { severity: "error", summary: "Unknown node type.", detail: "no `log_rows`", location: { step: "log" } },
              { severity: "warning", summary: "Never read.", location: { step: "gen" } },
              { severity: "error", summary: "No name.", location: { line: 1 } },
            ];
        return HttpResponse.json({ valid: issues.length === 0, issues });
      }),
    );
    const log = await screen.findByRole("group", { name: "log (log_rows)" });
    const error = await within(log).findByRole("status");
    expect(screen.getByRole("button", { name: "Run" })).toHaveAttribute("title", "Unknown node type.");
    expect(screen.getByRole("button", { name: "Run" })).toBeDisabled();
    expect(error).toHaveAccessibleName("1 error: Unknown node type.: no `log_rows`");
    expect(error).toHaveTextContent("1");
    expect(within(screen.getByRole("group", { name: "gen (generate_rows)" })).getByRole("status")).toHaveAccessibleName(
      "1 warning: Never read.",
    );
    await userEvent.click(screen.getByRole("button", { name: "Filter Rows" }));
    await waitFor(() => expect(within(log).queryByRole("status")).not.toBeInTheDocument());
  });

  it("adds a picked type, undoes and redoes it", async () => {
    const user = userEvent.setup();
    open();
    await user.click(await screen.findByRole("button", { name: "Filter Rows" }));
    expect(await screen.findByRole("group", { name: "filter_rows (filter_rows)" })).toBeInTheDocument();
    expect(screen.getByText("Unsaved")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Undo" }));
    await waitFor(() => expect(screen.queryByRole("group", { name: "filter_rows (filter_rows)" })).not.toBeInTheDocument());
    expect(screen.queryByText("Unsaved")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Redo" }));
    expect(await screen.findByRole("group", { name: "filter_rows (filter_rows)" })).toBeInTheDocument();
  });

  it("places a type dropped from the palette", async () => {
    open();
    const item = await screen.findByRole("button", { name: "Log Rows" });
    const data = new Map<string, string>();
    const dataTransfer = {
      setData: (k: string, v: string) => data.set(k, v),
      getData: (k: string) => data.get(k) ?? "",
      get types() {
        return [...data.keys()];
      },
      effectAllowed: "",
      dropEffect: "",
    };
    fireEvent.dragStart(item, { dataTransfer });
    const canvas = screen.getByRole("group", { name: "Canvas of p.pipeline.yaml" });
    fireEvent.dragOver(canvas, { dataTransfer });
    drop(canvas, dataTransfer);
    expect(await screen.findByRole("group", { name: "log_rows (log_rows)" })).toBeInTheDocument();
    // A drop without a step type is not ours.
    drop(canvas, { getData: () => "", types: [] });
    expect(screen.getAllByRole("group", { name: /\(log_rows\)/ })).toHaveLength(2);
  });

  it("saves the graph into the file's own text with its ETag, then saves again on the new one", async () => {
    const user = userEvent.setup();
    const seen = serveSave();
    open();
    await user.click(await screen.findByRole("button", { name: "Log Rows" }));
    await user.click(screen.getByRole("button", { name: /Save/ }));
    expect(await screen.findByText("Saved p.pipeline.yaml")).toBeInTheDocument();
    expect(seen[0].ifMatch).toBe('"e1"');
    expect(seen[0].body).toContain("# the nodes");
    expect(seen[0].body).toContain("- id: log_rows");
    expect(screen.queryByText("Unsaved")).not.toBeInTheDocument();
    // Ctrl+S on the canvas saves the next edit, on the ETag the first save got.
    await user.click(screen.getByRole("button", { name: "Generate Rows" }));
    // The palette button has focus now; keys reach the canvas once it does.
    screen.getByRole("group", { name: "Canvas of p.pipeline.yaml" }).focus();
    await user.keyboard("{Control>}s{/Control}");
    await waitFor(() => expect(seen).toHaveLength(2));
    expect(seen[1].ifMatch).toBe('"e2"');
    expect(seen[1].body).toContain("- id: generate_rows\n");
  });

  it("keeps the edits and says so when the file changed elsewhere", async () => {
    const user = userEvent.setup();
    serveSave(412);
    open();
    await user.click(await screen.findByRole("button", { name: "Log Rows" }));
    await user.click(screen.getByRole("button", { name: /Save/ }));
    expect(await screen.findByText(/changed since it was opened/)).toBeInTheDocument();
    expect(screen.getByText("Unsaved")).toBeInTheDocument();
  });

  it("reports other save failures with the server's message", async () => {
    const user = userEvent.setup();
    serveSave(500);
    open();
    await user.click(await screen.findByRole("button", { name: "Log Rows" }));
    await user.click(screen.getByRole("button", { name: /Save/ }));
    expect(await screen.findByText("Couldn't save: changed")).toBeInTheDocument();
  });
});
