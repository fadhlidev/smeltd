import { expect, test, writeFile } from "./fixtures";

/** A pipeline whose second step names a type the engine doesn't have. */
const BROKEN = `apiVersion: smeltd/v1
kind: Pipeline
name: badged
nodes:
  - id: gen
    type: generate_records
    limit: 1
  - id: log
    type: no_such_type
links:
  - { from: gen, to: log }
layout:
  gen: [40, 80]
  log: [360, 80]
`;

test.describe("Inline validation", () => {
  /** The engine's check badges the step it is about, and the badge goes once the step is fixed. */
  test("badges a step with the engine's problems until it is fixed", async ({ page, request, folder }) => {
    const path = `${folder}/badged.pipeline.yaml`;
    await writeFile(request, path, BROKEN);
    await page.goto("/projects");
    await page.getByRole("tree", { name: "Project files" }).getByRole("treeitem", { name: folder, exact: true }).click();
    await page.getByRole("treeitem", { name: "badged.pipeline.yaml", exact: true }).click();

    const canvas = page.getByRole("group", { name: `Canvas of ${path}` });
    const log = canvas.getByRole("group", { name: "log (no_such_type)" });
    await expect(log.getByRole("status")).toHaveAccessibleName(/^1 error: .*no_such_type/);
    await expect(canvas.getByRole("group", { name: "gen (generate_records)" }).getByRole("status")).toHaveCount(0);

    await page.getByRole("button", { name: /YAML/ }).click();
    const pane = page.getByRole("region", { name: `YAML of ${path}` });
    await pane.getByRole("textbox").click();
    await page.keyboard.press("ControlOrMeta+a");
    await page.keyboard.insertText(BROKEN.replace("no_such_type", "write_to_log"));
    await expect(canvas.getByRole("group", { name: "log (write_to_log)" }).getByRole("status")).toHaveCount(0);
  });
});
