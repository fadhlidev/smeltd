import { act, fireEvent, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { beforeEach, describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";

import { FileTabs } from "./file-tabs";
import { ProjectWorkspace } from "./project-workspace";
import { useTabsStore } from "./tabs-store";
import { apiError, renderWithQuery, serveTree } from "./test-utils";

startMswServer();
beforeEach(() => useTabsStore.setState({ paths: [], active: null }));

/** Serves `content` for every file read. */
function serveFiles(content = (path: string) => `content of ${path}`) {
  server.use(
    http.get(`${API}/files/*`, ({ request }) => {
      const path = decodeURIComponent(new URL(request.url).pathname.replace(`${API}/files/`, ""));
      return new HttpResponse(content(path), { headers: { etag: '"e"' } });
    }),
  );
}

describe("FileTabs", () => {
  it("asks to open a file when none is", () => {
    renderWithQuery(<FileTabs />);
    expect(screen.getByText("Open a file from the explorer.")).toBeInTheDocument();
  });

  it("shows a tab per open file and the active one's content", async () => {
    serveFiles();
    useTabsStore.setState({ paths: ["a/x.yaml", "y.yaml"], active: "y.yaml" });
    renderWithQuery(<FileTabs />);
    expect(screen.getByRole("tab", { name: "x.yaml" })).toHaveAttribute("aria-selected", "false");
    expect(screen.getByRole("tab", { name: "y.yaml" })).toHaveAttribute("aria-selected", "true");
    expect(screen.getByRole("status", { name: "Loading y.yaml" })).toBeInTheDocument();
    expect(await screen.findByLabelText("Content of y.yaml")).toHaveTextContent("content of y.yaml");
  });

  it("switches tabs by click and closes them by button or middle-click", async () => {
    const user = userEvent.setup();
    serveFiles();
    useTabsStore.setState({ paths: ["x.yaml", "y.yaml"], active: "y.yaml" });
    renderWithQuery(<FileTabs />);
    await user.click(screen.getByRole("tab", { name: "x.yaml" }));
    expect(await screen.findByLabelText("Content of x.yaml")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Close x.yaml" }));
    expect(useTabsStore.getState()).toMatchObject({ paths: ["y.yaml"], active: "y.yaml" });
    fireEvent(screen.getByRole("tab", { name: "y.yaml" }), new MouseEvent("auxclick", { bubbles: true, button: 2 }));
    expect(useTabsStore.getState().paths).toEqual(["y.yaml"]);
    fireEvent(screen.getByRole("tab", { name: "y.yaml" }), new MouseEvent("auxclick", { bubbles: true, button: 1 }));
    expect(screen.getByText("Open a file from the explorer.")).toBeInTheDocument();
  });

  it("says when a file is empty or can't be read", async () => {
    serveFiles((path) => (path === "e.yaml" ? "" : "x"));
    server.use(http.get(`${API}/files/bad.yaml`, () => apiError(404, '"bad.yaml" doesn\'t exist.')));
    useTabsStore.setState({ paths: ["e.yaml", "bad.yaml"], active: "e.yaml" });
    renderWithQuery(<FileTabs />);
    expect(await screen.findByText("This file is empty.")).toBeInTheDocument();
    act(() => useTabsStore.getState().open("bad.yaml"));
    expect(await screen.findByRole("alert")).toHaveTextContent('"bad.yaml" doesn\'t exist.');
  });
});

describe("ProjectWorkspace", () => {
  it("puts the explorer next to the editor, and opening a file shows it", async () => {
    const user = userEvent.setup();
    serveTree();
    serveFiles();
    renderWithQuery(<ProjectWorkspace />);
    expect(screen.getByRole("complementary", { name: "Explorer" })).toBeInTheDocument();
    expect(screen.getByRole("region", { name: "Editor" })).toBeInTheDocument();
    await user.click(await screen.findByRole("treeitem", { name: "smeltd.yaml" }));
    expect(await screen.findByLabelText("Content of smeltd.yaml")).toHaveTextContent("content of smeltd.yaml");
  });
});
