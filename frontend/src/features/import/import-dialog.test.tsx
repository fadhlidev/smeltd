import { createEvent, fireEvent, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeAll, describe, expect, it, vi } from "vitest";

import { mockCanvasLayout, serveCatalog } from "@/features/canvas/test-utils";
import { startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import { ImportDialog } from "./import-dialog";
import { PREVIEW, PIPELINE_FILE, serveApply, servePreview, upload } from "./test-utils";

startMswServer();
beforeAll(mockCanvasLayout);

/** Opens the dialog; returns the callbacks it was given. */
function open() {
  serveCatalog();
  const onClose = vi.fn();
  const onImported = vi.fn();
  const view = renderWithQuery(<ImportDialog open onClose={onClose} onImported={onImported} />);
  return { ...view, onClose, onImported };
}

/** Picks `files` in the dialog's file input. */
async function pick(...files: File[]) {
  await userEvent.upload(screen.getByLabelText("Files to import"), files);
}

describe("ImportDialog: upload", () => {
  it("previews picked files and shows the first produced file", async () => {
    const seen = servePreview();
    open();
    expect(screen.getByRole("button", { name: "Import" })).toBeDisabled();
    await pick(upload("load.ktr"));
    const list = await screen.findByRole("list", { name: "Files to import" });
    expect(seen).toEqual([{ files: 1, folder: null, overwrite: null }]);
    expect(within(list).getByRole("button", { name: "load.pipeline.yaml" })).toHaveAttribute("aria-current", "true");
    expect(within(list).getByText("Exists")).toBeInTheDocument();
    expect(await screen.findByRole("group", { name: "Preview of load.pipeline.yaml" })).toBeInTheDocument();
    expect(screen.getByRole("tab", { name: "Report (3)" })).toBeInTheDocument();
  });

  it("previews dropped files", async () => {
    const seen = servePreview();
    open();
    const zone = screen.getByRole("group", { name: "Drop files to import" });
    fireEvent.dragOver(zone);
    fireEvent.dragLeave(zone);
    fireEvent.drop(zone, { dataTransfer: { files: [upload("a.zip")] } });
    await screen.findByRole("list", { name: "Files to import" });
    expect(seen[0]?.files).toBe(1);
  });

  it("ignores a drop without files", () => {
    open();
    const zone = screen.getByRole("group", { name: "Drop files to import" });
    const ev = createEvent.drop(zone, { dataTransfer: { files: [] } });
    fireEvent(zone, ev);
    expect(screen.queryByRole("list", { name: "Files to import" })).not.toBeInTheDocument();
  });

  it("says why an upload is refused", async () => {
    servePreview(PREVIEW, 400);
    open();
    await pick(upload("x.ktr"));
    expect(await screen.findByRole("alert")).toHaveTextContent("bad upload");
  });
});

describe("ImportDialog: preview", () => {
  it("shows a file's YAML and report, and the whole report with secrets", async () => {
    servePreview();
    open();
    await pick(upload("load.ktr"));
    await screen.findByRole("list", { name: "Files to import" });
    await userEvent.click(screen.getByRole("tab", { name: "YAML" }));
    expect(await screen.findByRole("textbox", { name: "YAML of load.pipeline.yaml" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("tab", { name: "Report (3)" }));
    expect(within(screen.getByRole("list", { name: "Import report" })).getAllByRole("listitem")).toHaveLength(3);

    await userEvent.click(screen.getByRole("button", { name: "Report" }));
    expect(screen.getByRole("note", { name: "Secrets to store" })).toHaveTextContent("DB_PASSWORD");
    const report = screen.getByRole("list", { name: "Import report" });
    expect(within(report).getAllByRole("listitem")[0]).toHaveTextContent("broken.ktr could not be read.");
    await userEvent.click(within(report).getByText("Odd has no counterpart; replace it."));
    expect(await screen.findByText("type OddStep")).toBeInTheDocument();
  });

  it("shows a connection as YAML only", async () => {
    servePreview();
    open();
    await pick(upload("load.ktr"));
    await userEvent.click(await screen.findByRole("button", { name: "connections/db.yaml" }));
    expect(screen.queryByRole("tab", { name: "Canvas" })).not.toBeInTheDocument();
    expect(await screen.findByRole("textbox", { name: "YAML of connections/db.yaml" })).toBeInTheDocument();
  });

  it("says when there is nothing to report", async () => {
    servePreview({ files: [], report: [] });
    open();
    await pick(upload("load.ktr"));
    expect(await screen.findByText("Nothing to report")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Import 0" })).toBeDisabled();
  });

  it("previews again into another folder, and starts over", async () => {
    const seen = servePreview();
    open();
    await pick(upload("load.ktr"));
    await screen.findByRole("list", { name: "Files to import" });
    await userEvent.type(screen.getByRole("textbox", { name: "Folder" }), "etl{Enter}");
    await waitFor(() => expect(seen.map((s) => s.folder)).toEqual([null, "etl"]));
    // Leaving the field without a change asks nothing more.
    await userEvent.click(screen.getByRole("button", { name: "Report" }));
    expect(seen).toHaveLength(2);
    await userEvent.click(screen.getByRole("button", { name: "Start over" }));
    expect(screen.getByRole("group", { name: "Drop files to import" })).toBeInTheDocument();
  });
});

describe("ImportDialog: apply", () => {
  it("needs Replace for existing files, then writes and opens the pipeline", async () => {
    servePreview();
    const seen = serveApply();
    const { onImported } = open();
    await pick(upload("load.ktr"));
    const go = await screen.findByRole("button", { name: "Import 2" });
    expect(go).toBeDisabled();
    await userEvent.click(screen.getByRole("checkbox", { name: "Replace existing files" }));
    await userEvent.click(go);
    await waitFor(() => expect(onImported).toHaveBeenCalledWith(PIPELINE_FILE.path));
    expect(seen).toEqual([{ files: 1, folder: null, overwrite: "true" }]);
    expect(await screen.findByText("Imported 2 files")).toBeInTheDocument();
  });

  it("imports without a clash straight away, and toasts a refusal", async () => {
    servePreview({ files: [PIPELINE_FILE], report: [] });
    serveApply(409);
    const { onImported } = open();
    await pick(upload("load.ktr"));
    await userEvent.click(await screen.findByRole("button", { name: "Import 1" }));
    expect(await screen.findByText("Couldn't import: connections/db.yaml exists")).toBeInTheDocument();
    expect(onImported).not.toHaveBeenCalled();
  });

  it("closes on Escape", async () => {
    const { onClose } = open();
    await userEvent.keyboard("{Escape}");
    expect(onClose).toHaveBeenCalled();
  });
});
