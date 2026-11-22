import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";

import { Explorer } from "./explorer";
import { useTabsStore } from "./tabs-store";
import { apiError, renderWithQuery, serveTree } from "./test-utils";

startMswServer();
beforeEach(() => useTabsStore.setState({ paths: [], active: null }));

/**
 * Renders the explorer over the sample project and waits for the tree. Rows
 * are focused by clicking them (as a user would): headless-tree tracks focus
 * through its own handlers, not through `element.focus()`.
 */
async function renderExplorer() {
  serveTree();
  renderWithQuery(<Explorer />);
  await screen.findByRole("tree");
}

/** Records the bodies of `PATCH /files/*` and answers `answer`. */
function recordMoves(answer = () => HttpResponse.json({ from: "", to: "" })) {
  const moves: { from: string; body: unknown }[] = [];
  server.use(
    http.patch(`${API}/files/*`, async ({ request }) => {
      moves.push({ from: new URL(request.url).pathname, body: await request.json() });
      return answer();
    }),
  );
  return moves;
}

describe("Explorer: rename", () => {
  it("renames in place with F2 + Enter and follows the open tab", async () => {
    const user = userEvent.setup();
    const moves = recordMoves();
    useTabsStore.setState({ paths: ["smeltd.yaml"], active: "smeltd.yaml" });
    await renderExplorer();
    await user.click(screen.getByRole("treeitem", { name: "smeltd.yaml" }));
    await user.keyboard("[F2]");
    const field = await screen.findByRole("textbox", { name: "New name for smeltd.yaml" });
    expect(field).toHaveFocus();
    await user.clear(field);
    await user.type(field, "main.yaml{Enter}");
    await waitFor(() => expect(moves).toHaveLength(1));
    expect(moves[0]).toEqual({ from: "/api/smeltd/files/smeltd.yaml", body: { to: "main.yaml" } });
    await waitFor(() => expect(useTabsStore.getState().active).toBe("main.yaml"));
  });

  it("starts from the row menu, and Escape cancels without a request", async () => {
    const user = userEvent.setup();
    const moves = recordMoves();
    await renderExplorer();
    await user.click(screen.getByRole("button", { name: "Actions for smeltd.yaml" }));
    await user.click(screen.getByRole("menuitem", { name: "Rename" }));
    const field = await screen.findByRole("textbox", { name: "New name for smeltd.yaml" });
    await user.type(field, "x{Escape}");
    expect(screen.queryByRole("textbox", { name: /New name/ })).toBeNull();
    expect(moves).toEqual([]);
  });

  it("sends nothing for an unchanged name, and explains a refused one", async () => {
    const user = userEvent.setup();
    const moves = recordMoves();
    await renderExplorer();
    await user.click(screen.getByRole("treeitem", { name: "smeltd.yaml" }));
    await user.keyboard("[F2]{Enter}");
    // Focus goes back to the row on the next tick once the field closes.
    await waitFor(() => expect(screen.getByRole("treeitem", { name: "smeltd.yaml" })).toHaveFocus());
    await user.keyboard("[F2]");
    const field = await screen.findByRole("textbox", { name: "New name for smeltd.yaml" });
    await user.clear(field);
    await user.type(field, "a/b{Enter}");
    expect(await screen.findByText("A name can't contain /.")).toBeInTheDocument();
    expect(moves).toEqual([]);
  });

  it("shows the server's reason when the move fails", async () => {
    const user = userEvent.setup();
    recordMoves(() => apiError(409, '"main.yaml" already exists.'));
    await renderExplorer();
    await user.click(screen.getByRole("treeitem", { name: "smeltd.yaml" }));
    await user.keyboard("[F2]");
    const field = await screen.findByRole("textbox", { name: "New name for smeltd.yaml" });
    await user.clear(field);
    await user.type(field, "main.yaml{Enter}");
    expect(await screen.findByText('"main.yaml" already exists.')).toBeInTheDocument();
  });
});

describe("Explorer: delete", () => {
  /** Records `DELETE /files/*` requests as "path search". */
  function recordDeletes() {
    const seen: string[] = [];
    server.use(
      http.delete(`${API}/files/*`, ({ request }) => {
        const url = new URL(request.url);
        seen.push(`${url.pathname}${url.search}`);
        return new HttpResponse(null, { status: 204 });
      }),
    );
    return seen;
  }

  it("asks first, then deletes a folder with what's inside and closes its tabs", async () => {
    const user = userEvent.setup();
    const seen = recordDeletes();
    useTabsStore.setState({ paths: ["pipelines/daily.pipeline.yaml"], active: "pipelines/daily.pipeline.yaml" });
    await renderExplorer();
    await user.click(screen.getByRole("button", { name: "Actions for pipelines" }));
    await user.click(screen.getByRole("menuitem", { name: "Delete" }));
    const dialog = screen.getByRole("alertdialog", { name: "Delete pipelines?" });
    expect(dialog).toHaveTextContent("every file in it");
    await user.click(screen.getByRole("button", { name: "Delete" }));
    await waitFor(() => expect(seen).toEqual(["/api/smeltd/files/pipelines?recursive=true"]));
    await waitFor(() => expect(useTabsStore.getState().paths).toEqual([]));
  });

  it("opens the confirmation with the Delete key; Cancel keeps the file", async () => {
    const user = userEvent.setup();
    const seen = recordDeletes();
    await renderExplorer();
    await user.click(screen.getByRole("treeitem", { name: "smeltd.yaml" }));
    await user.keyboard("{Delete}");
    expect(await screen.findByRole("alertdialog", { name: "Delete smeltd.yaml?" })).toHaveTextContent(
      "The file can be restored from its history.",
    );
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("alertdialog")).toBeNull();
    expect(seen).toEqual([]);
  });
});
