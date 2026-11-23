import { expect, test, writeFile } from "./fixtures";

/** Three steps stacked at one place, so Arrange has something to untangle. */
const PIPELINE = `apiVersion: smeltd/v1
kind: Pipeline
name: tidy
nodes:
  - id: gen
    type: generate_records
    limit: 1
  - id: mid
    type: write_to_log
  - id: end
    type: write_to_log
links:
  - { from: gen, to: mid }
  - { from: mid, to: end }
layout:
  gen: [40, 80]
  mid: [40, 80]
  end: [40, 80]
`;

test.describe("Arrange and notes", () => {
  /**
   * Arrange lays the steps out left to right; a note is added, written and
   * saved into `notes:`, and the engine accepts the saved file.
   */
  test("lays out the steps and keeps a sticky note in the file", async ({ page, request, folder }) => {
    const path = `${folder}/tidy.pipeline.yaml`;
    await writeFile(request, path, PIPELINE);
    await page.goto("/projects");
    await page.getByRole("tree", { name: "Project files" }).getByRole("treeitem", { name: folder, exact: true }).click();
    await page.getByRole("treeitem", { name: "tidy.pipeline.yaml", exact: true }).click();

    const canvas = page.getByRole("group", { name: `Canvas of ${path}` });
    const box = async (name: string) => (await canvas.getByRole("group", { name }).boundingBox())!;
    await expect(canvas.getByRole("group", { name: "end (write_to_log)" })).toBeVisible();
    await page.getByRole("button", { name: /Arrange/ }).click();
    await expect.poll(async () => (await box("mid (write_to_log)")).x - (await box("gen (generate_records)")).x).toBeGreaterThan(50);
    expect((await box("end (write_to_log)")).x).toBeGreaterThan((await box("mid (write_to_log)")).x);

    await page.getByRole("button", { name: /Note/ }).click();
    const note = canvas.getByRole("group", { name: "Note 1" });
    await note.dblclick();
    await page.getByRole("textbox", { name: "Note text" }).fill("Generates one record, then logs it twice.");
    await page.keyboard.press("ControlOrMeta+Enter");
    await expect(note).toContainText("logs it twice");

    await page.getByRole("button", { name: /Save/ }).click();
    await expect(page.getByText(`Saved ${path}`)).toBeVisible();
    const saved = await (await request.get(`/api/smeltd/files/${path}`)).text();
    expect(saved).toContain("notes:");
    expect(saved).toContain("text: Generates one record, then logs it twice.");
    expect(saved).not.toContain("mid: [40, 80]");

    const check = await request.post("/api/smeltd/validate", { data: saved, headers: { "content-type": "application/yaml" } });
    expect(check.ok()).toBe(true);
    expect((await check.json()).valid).toBe(true);
  });
});
