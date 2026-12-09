import { useQuery } from "@tanstack/react-query";
import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { EditorView } from "@uiw/react-codemirror";
import { HttpResponse, http } from "msw";
import { beforeAll, describe, expect, it } from "vitest";

import { fileQuery } from "@/lib/smeltd/files";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery, testClient } from "@/test/query";

import { DefinitionEditor } from "./definition-editor";
import { mockCanvasLayout, PIPELINE, serveCatalog } from "./test-utils";

startMswServer();
beforeAll(mockCanvasLayout);

/** The editor fed from the file query, as the file view feeds it. */
function FromQuery() {
  const { data } = useQuery({ ...fileQuery("p.pipeline.yaml"), staleTime: Infinity });
  return data ? <DefinitionEditor path="p.pipeline.yaml" file={data} /> : null;
}

/**
 * Opens the editor on {@link PIPELINE} with the YAML pane shown. `/validate`
 * answers `issues` and records the texts it was asked about.
 */
async function openWithYaml(issues: unknown[] = []) {
  serveCatalog();
  const checked: string[] = [];
  server.use(
    http.post(`${API}/validate`, async ({ request }) => {
      checked.push(await request.text());
      return HttpResponse.json({ valid: issues.length === 0, name: "hello", issues });
    }),
  );
  const client = testClient();
  client.setQueryData(fileQuery("p.pipeline.yaml").queryKey, { content: PIPELINE, etag: '"e1"' });
  renderWithQuery(<FromQuery />, client);
  await userEvent.click(await screen.findByRole("button", { name: /YAML/ }));
  return { checked, pane: screen.getByRole("region", { name: "YAML of p.pipeline.yaml" }) };
}

/** The CodeMirror view of the YAML pane. */
function yamlView(pane: HTMLElement): EditorView {
  const content = pane.querySelector(".cm-content");
  const view = content && EditorView.findFromDOM(content as HTMLElement);
  if (!view) throw new Error("no YAML editor");
  return view;
}

/** Replaces the pane's whole text with `text`, as typing would. */
function typeText(pane: HTMLElement, text: string) {
  const view = yamlView(pane);
  act(() => view.dispatch({ changes: { from: 0, to: view.state.doc.length, insert: text } }));
}

describe("YAML pane", () => {
  it("shows the file and follows canvas edits", async () => {
    const { pane, checked } = await openWithYaml();
    expect(yamlView(pane).state.doc.toString()).toBe(PIPELINE);
    await userEvent.click(await screen.findByRole("button", { name: "Filter Rows" }));
    await waitFor(() => expect(yamlView(pane).state.doc.toString()).toContain("- id: filter_rows"));
    expect(yamlView(pane).state.doc.toString()).toContain("# the nodes");
    // The debounced check of the edit lands before the test ends.
    await waitFor(() => expect(checked.at(-1)).toContain("- id: filter_rows"));
  });

  it("redraws the canvas from typed text, as one undoable edit", async () => {
    const { pane } = await openWithYaml();
    typeText(pane, PIPELINE.replace("id: log", "id: sink").replace("to: log", "to: sink").replace("  log: [240, 0]", "  sink: [240, 0]"));
    expect(await screen.findByRole("group", { name: "sink (log_rows)" })).toBeInTheDocument();
    expect(screen.getByText("Unsaved")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Undo" }));
    expect(await screen.findByRole("group", { name: "log (log_rows)" })).toBeInTheDocument();
    await waitFor(() => expect(yamlView(pane).state.doc.toString()).toBe(PIPELINE));
    expect(screen.queryByText("Unsaved")).not.toBeInTheDocument();
  });

  it("keeps text that can't be read, says why, and holds the save until fixed", async () => {
    const { pane } = await openWithYaml();
    await userEvent.click(await screen.findByRole("button", { name: "Filter Rows" }));
    typeText(pane, "kind: [");
    expect(within(pane).getByRole("alert")).toHaveTextContent("can't be read");
    expect(screen.getByRole("group", { name: "filter_rows (filter_rows)" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Save/ })).toBeDisabled();
    expect(yamlView(pane).state.doc.toString()).toBe("kind: [");
    typeText(pane, PIPELINE.replace("kind: Pipeline", "kind: Workflow"));
    expect(within(pane).getByRole("alert")).toHaveTextContent("keep `kind: Pipeline`");
    typeText(pane, PIPELINE);
    expect(within(pane).queryByRole("alert")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Save/ })).toBeEnabled();
  });

  it("saves the typed text with what the canvas changed", async () => {
    const seen: string[] = [];
    server.use(
      http.put(`${API}/files/p.pipeline.yaml`, async ({ request }) => {
        seen.push(await request.text());
        return HttpResponse.json({ path: "p.pipeline.yaml", etag: '"e2"', size: 1 });
      }),
    );
    const { pane, checked } = await openWithYaml();
    typeText(pane, PIPELINE.replace("name: hello", "name: renamed # typed"));
    await userEvent.click(screen.getByRole("button", { name: "Filter Rows" }));
    await userEvent.click(screen.getByRole("button", { name: /Save/ }));
    await waitFor(() => expect(seen).toHaveLength(1));
    expect(seen[0]).toContain("name: renamed # typed");
    expect(seen[0]).toContain("- id: filter_rows");
    // The debounced check of the last text must land before the handlers reset.
    await waitFor(() => expect(checked.at(-1)).toContain("- id: filter_rows"));
  });

  it("marks the engine's problems in the text", async () => {
    const { pane, checked } = await openWithYaml([
      { severity: "error", summary: "Unknown node type.", detail: "no `log_rows`", location: { line: 9, column: 11, step: "log" } },
    ]);
    await waitFor(() => expect(checked).toContain(PIPELINE));
    await waitFor(() => expect(pane.querySelector(".cm-lintRange-error")).not.toBeNull());
    expect(pane.querySelector(".cm-lint-marker-error")).not.toBeNull();
  });

  it("drops an unreadable draft when the pane closes", async () => {
    const { pane } = await openWithYaml();
    typeText(pane, "kind: [");
    await userEvent.click(screen.getByRole("button", { name: /YAML/ }));
    expect(screen.queryByRole("region", { name: "YAML of p.pipeline.yaml" })).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Filter Rows" }));
    expect(screen.getByRole("button", { name: /Save/ })).toBeEnabled();
  });
});
