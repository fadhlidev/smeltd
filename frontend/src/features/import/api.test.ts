import { describe, expect, it } from "vitest";

import { startMswServer } from "@/test/msw";

import { applyImport, importForm, previewImport, sourceName } from "./api";
import { PREVIEW, serveApply, servePreview, upload } from "./test-utils";

startMswServer();

describe("sourceName / importForm", () => {
  it("names a file by its folder path when the browser knows it", () => {
    const file = upload("a.ktr");
    expect(sourceName(file)).toBe("a.ktr");
    Object.defineProperty(file, "webkitRelativePath", { value: "jobs/a.ktr" });
    expect(sourceName(file)).toBe("jobs/a.ktr");
  });

  it("sends every file, the folder when set, and overwrite when given", () => {
    const form = importForm({ files: [upload("a.ktr"), upload("b.kjb")], folder: " etl " }, false);
    expect(form.getAll("file").map((f) => (f as File).name)).toEqual(["a.ktr", "b.kjb"]);
    expect(form.get("folder")).toBe("etl");
    expect(form.get("overwrite")).toBe("false");
    const bare = importForm({ files: [], folder: "  " });
    expect(bare.has("folder")).toBe(false);
    expect(bare.has("overwrite")).toBe(false);
  });
});

describe("previewImport / applyImport", () => {
  it("posts the form and answers the preview", async () => {
    const seen = servePreview();
    await expect(previewImport({ files: [upload("a.ktr")], folder: "" })).resolves.toEqual(PREVIEW);
    expect(seen).toEqual([{ files: 1, folder: null, overwrite: null }]);
  });

  it("applies with overwrite and answers what was written", async () => {
    const seen = serveApply();
    const done = await applyImport({ files: [upload("a.ktr")], folder: "etl" }, true);
    expect(done.files.map((f) => f.path)).toEqual(["load.pipeline.yaml", "connections/db.yaml"]);
    expect(seen).toEqual([{ files: 1, folder: "etl", overwrite: "true" }]);
  });

  it("rejects on an error answer", async () => {
    serveApply(409);
    await expect(applyImport({ files: [upload("a.ktr")], folder: "" }, false)).rejects.toThrow();
  });
});
