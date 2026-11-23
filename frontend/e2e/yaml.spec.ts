import { expect, test, writeFile } from "./fixtures";

/** A pipeline with a comment the YAML pane must keep. */
const PIPELINE = `apiVersion: smeltd/v1
kind: Pipeline
name: typed
# the steps
nodes:
  - id: gen
    type: generate_records
    limit: 1
  - id: log
    type: write_to_log
links:
  - { from: gen, to: log }
layout:
  gen: [40, 80]
  log: [360, 80]
`;

/** {@link PIPELINE} with step `log` renamed to `sink` (link and position too). */
const RENAMED = PIPELINE.replace("id: log", "id: sink").replace("to: log", "to: sink").replace("  log: [", "  sink: [");

test.describe("YAML pane", () => {
  /**
   * The pane shows the file beside the canvas; typed text redraws the
   * canvas, the engine's check marks a bad type in the text, and saving
   * writes the typed text as is.
   */
  test("edits the definition as text, in sync with the canvas", async ({ page, request, folder }) => {
    const path = `${folder}/typed.pipeline.yaml`;
    await writeFile(request, path, PIPELINE);
    await page.goto("/projects");
    await page.getByRole("tree", { name: "Project files" }).getByRole("treeitem", { name: folder, exact: true }).click();
    await page.getByRole("treeitem", { name: "typed.pipeline.yaml", exact: true }).click();

    const canvas = page.getByRole("group", { name: `Canvas of ${path}` });
    await expect(canvas.getByRole("group", { name: "log (write_to_log)" })).toBeVisible();
    await page.getByRole("button", { name: /YAML/ }).click();
    const pane = page.getByRole("region", { name: `YAML of ${path}` });
    await expect(pane).toContainText("# the steps");

    // insertText skips the editor's auto-indent, so the text lands exactly as written.
    await pane.getByRole("textbox").click();
    await page.keyboard.press("ControlOrMeta+a");
    await page.keyboard.insertText(RENAMED);
    await expect(canvas.getByRole("group", { name: "sink (write_to_log)" })).toBeVisible();
    await expect(page.getByText("Unsaved")).toBeVisible();

    await page.keyboard.press("ControlOrMeta+a");
    await page.keyboard.insertText("kind: [");
    await expect(pane.getByRole("alert")).toBeVisible();
    await expect(page.getByRole("button", { name: /Save/ })).toBeDisabled();
    await expect(canvas.getByRole("group", { name: "sink (write_to_log)" })).toBeVisible();

    await page.keyboard.press("ControlOrMeta+a");
    await page.keyboard.insertText(RENAMED.replace("type: write_to_log", "type: no_such_type"));
    await expect(pane.getByRole("alert")).toBeHidden();
    await expect(pane.locator(".cm-lintRange-error").first()).toBeVisible();

    await page.keyboard.press("ControlOrMeta+a");
    await page.keyboard.insertText(RENAMED);
    await page.getByRole("button", { name: /Save/ }).click();
    await expect(page.getByText(`Saved ${path}`)).toBeVisible();
    const saved = await (await request.get(`/api/smeltd/files/${path}`)).text();
    expect(saved).toBe(RENAMED);
  });
});
