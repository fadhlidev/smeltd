import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it } from "vitest";

import { serveCatalog } from "@/features/canvas/test-utils";
import { PIPELINE_FILE, serveApply, servePreview, upload } from "@/features/import/test-utils";
import { API, server, startMswServer } from "@/test/msw";

import { Explorer } from "./explorer";
import { useTabsStore } from "./tabs-store";
import { apiError, renderWithQuery, serveTree } from "./test-utils";

startMswServer();
beforeEach(() => useTabsStore.setState({ paths: [], active: null }));

/** Renders the explorer over the sample project and waits for the tree. */
async function renderExplorer() {
  serveTree();
  const view = renderWithQuery(<Explorer />);
  const tree = await screen.findByRole("tree", { name: "Project files" });
  return { ...view, tree };
}

/** Names of the visible rows, in order. */
function rowNames() {
  return screen.queryAllByRole("treeitem").map((row) => row.getAttribute("aria-label"));
}

describe("Explorer: loading and states", () => {
  it("shows a loading state, then the top level, folders first", async () => {
    serveTree();
    renderWithQuery(<Explorer />);
    expect(screen.getByRole("status", { name: "Loading files" })).toBeInTheDocument();
    // The tree shows before its rows are laid out; wait for the rows, not the tree.
    await waitFor(() => expect(rowNames()).toEqual(["pipelines", "smeltd.yaml"]));
  });

  it("says so when the project has no files", async () => {
    serveTree([]);
    renderWithQuery(<Explorer />);
    expect(await screen.findByText("No files yet")).toBeInTheDocument();
  });

  it("shows the server's message when the list can't load", async () => {
    server.use(http.get(`${API}/files`, () => apiError(500, "disk on fire")));
    renderWithQuery(<Explorer />);
    expect(await screen.findByText("disk on fire")).toBeInTheDocument();
    expect(screen.getByText("Can't load the files")).toBeInTheDocument();
  });
});

describe("Explorer: browsing", () => {
  it("opens a folder on click and a file in a tab", async () => {
    const user = userEvent.setup();
    await renderExplorer();
    await user.click(screen.getByRole("treeitem", { name: "pipelines" }));
    expect(rowNames()).toEqual(["pipelines", "daily.pipeline.yaml", "smeltd.yaml"]);
    expect(screen.getByRole("treeitem", { name: "pipelines" })).toHaveAttribute("aria-expanded", "true");
    await user.click(screen.getByRole("treeitem", { name: "daily.pipeline.yaml" }));
    expect(useTabsStore.getState()).toMatchObject({ paths: ["pipelines/daily.pipeline.yaml"] });
    expect(screen.getByRole("treeitem", { name: "daily.pipeline.yaml" })).toHaveAttribute("data-active", "true");
  });

  it("works from the keyboard: arrows move and open, Enter opens", async () => {
    const user = userEvent.setup();
    await renderExplorer();
    screen.getByRole("treeitem", { name: "pipelines" }).focus();
    await user.keyboard("{ArrowRight}");
    await waitFor(() => expect(rowNames()).toContain("daily.pipeline.yaml"));
    await user.keyboard("{ArrowDown}");
    // headless-tree moves DOM focus on the next tick.
    await waitFor(() => expect(screen.getByRole("treeitem", { name: "daily.pipeline.yaml" })).toHaveFocus());
    await user.keyboard("{Enter}");
    expect(useTabsStore.getState().active).toBe("pipelines/daily.pipeline.yaml");
    await user.keyboard("{ArrowUp}");
    await waitFor(() => expect(screen.getByRole("treeitem", { name: "pipelines" })).toHaveFocus());
    await user.keyboard("{Enter}");
    await waitFor(() => expect(rowNames()).toEqual(["pipelines", "smeltd.yaml"]));
    await user.keyboard("{Enter}");
    await waitFor(() => expect(rowNames()).toContain("daily.pipeline.yaml"));
  });

  it("search shows matches with the folders leading to them, or says nothing matches", async () => {
    const user = userEvent.setup();
    await renderExplorer();
    const field = screen.getByRole("searchbox", { name: "Search files" });
    await user.type(field, "daily");
    expect(rowNames()).toEqual(["pipelines", "daily.pipeline.yaml"]);
    await user.clear(field);
    await user.type(field, "zzz");
    expect(screen.getByText('No file or folder name contains "zzz".')).toBeInTheDocument();
    await user.clear(field);
    expect(rowNames()).toEqual(["pipelines", "smeltd.yaml"]);
  });
});

describe("Explorer: new file", () => {
  it("creates the file at the typed path, opens it and refreshes the tree", async () => {
    const user = userEvent.setup();
    const created: string[] = [];
    server.use(
      http.put(`${API}/files/*`, ({ request }) => {
        created.push(new URL(request.url).pathname);
        return HttpResponse.json({ path: "n.yaml", etag: '"e"', size: 0 }, { status: 201 });
      }),
    );
    await renderExplorer();
    await user.click(screen.getByRole("button", { name: "New file" }));
    const dialog = screen.getByRole("dialog", { name: "New file" });
    await user.type(within(dialog).getByRole("textbox", { name: "File path" }), "flows/n.yaml");
    await user.click(within(dialog).getByRole("button", { name: "Create" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(created).toEqual(["/api/v1/files/flows/n.yaml"]);
    expect(useTabsStore.getState().active).toBe("flows/n.yaml");
  });

  it("explains a bad path without sending it, and keeps the dialog on a server refusal", async () => {
    const user = userEvent.setup();
    server.use(http.put(`${API}/files/*`, () => apiError(412, '"smeltd.yaml" already exists.')));
    await renderExplorer();
    await user.click(screen.getByRole("button", { name: "New file" }));
    const field = screen.getByRole("textbox", { name: "File path" });
    await user.type(field, "../x{Enter}");
    expect(screen.getByRole("alert")).toHaveTextContent("Names can't start with a dot.");
    expect(field).toHaveAttribute("aria-invalid", "true");
    await user.clear(field);
    await user.type(field, "smeltd.yaml{Enter}");
    expect(await screen.findByText('"smeltd.yaml" already exists.')).toBeInTheDocument();
    expect(screen.getByRole("dialog", { name: "New file" })).toBeInTheDocument();
    await user.keyboard("{Escape}");
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("selects the matching template and targets the folder when asked from a folder's menu", async () => {
    const user = userEvent.setup();
    await renderExplorer();
    await user.click(screen.getByRole("button", { name: "Actions for pipelines" }));
    await user.click(screen.getByRole("menuitem", { name: "New file here" }));
    await user.type(screen.getByRole("textbox", { name: "File path" }), "daily");
    expect(screen.getByText("Creates: pipelines/daily.pipeline.yaml")).toBeInTheDocument();
  });
});

describe("Explorer: import", () => {
  it("imports into the project, then opens the first definition", async () => {
    const user = userEvent.setup();
    serveCatalog();
    servePreview({ files: [PIPELINE_FILE], report: [] });
    serveApply();
    await renderExplorer();
    await user.click(screen.getByRole("button", { name: "Import" }));
    const dialog = screen.getByRole("dialog", { name: "Import" });
    await user.upload(within(dialog).getByLabelText("Files to import"), upload("load.ktr"));
    await user.click(await within(dialog).findByRole("button", { name: "Import 1" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(useTabsStore.getState().active).toBe("load.pipeline.yaml");
  });

  it("is not offered to viewers", async () => {
    server.use(http.get(`${API}/auth/me`, () => HttpResponse.json({ enabled: true, user: "v", role: "viewer" })));
    await renderExplorer();
    await waitFor(() => expect(screen.queryByRole("button", { name: "Import" })).toBeNull());
  });
});
