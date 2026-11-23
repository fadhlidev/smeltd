import { expect, test, writeFile } from "./fixtures";

/** A pipeline with a comment the canvas must keep, two steps, no link. */
const PIPELINE = `apiVersion: smeltd/v1
kind: Pipeline
name: draw
# the steps
nodes:
  - id: gen
    type: generate_records
    limit: 1
  - id: log
    type: write_to_log
layout:
  gen: [40, 80]
  log: [360, 80]
`;

test.describe("Canvas", () => {
  /**
   * Links two steps by dragging between their handles, adds a third from the
   * palette, saves with Ctrl+S, and the backend file holds the edits with the
   * comment intact.
   */
  test("links, adds and saves a pipeline", async ({ page, request, folder }) => {
    const path = `${folder}/draw.pipeline.yaml`;
    await writeFile(request, path, PIPELINE);
    await page.goto("/projects");
    await page.getByRole("tree", { name: "Project files" }).getByRole("treeitem", { name: folder, exact: true }).click();
    await page.getByRole("treeitem", { name: "draw.pipeline.yaml", exact: true }).click();

    const canvas = page.getByRole("group", { name: `Canvas of ${path}` });
    await expect(canvas.getByRole("group", { name: "gen (generate_records)" })).toBeVisible();
    await expect(canvas.locator(".react-flow__edge")).toHaveCount(0);

    await canvas.getByLabel("gen output").dragTo(canvas.getByLabel("log input"));
    await expect(canvas.locator(".react-flow__edge")).toHaveCount(1);
    await expect(page.getByText("Unsaved")).toBeVisible();

    await page.getByRole("navigation", { name: "Palette of nodes" }).getByRole("button", { name: "write_to_log" }).click();
    await expect(canvas.getByRole("group", { name: /\(write_to_log\)$/ })).toHaveCount(2);

    await canvas.click({ position: { x: 5, y: 5 } });
    await page.keyboard.press("ControlOrMeta+s");
    await expect(page.getByText(`Saved ${path}`)).toBeVisible();
    await expect(page.getByText("Unsaved")).toBeHidden();

    const saved = await (await request.get(`/api/smeltd/files/${path}`)).text();
    expect(saved).toContain("# the steps");
    expect(saved).toMatch(/links:\n\s+- \{? ?from: gen, to: log/);
    expect(saved).toContain("- id: write_to_log");
  });

  /** Undo takes the last edit back, Ctrl+Z on the canvas or the toolbar button. */
  test("undoes and redoes an edit", async ({ page, request, folder }) => {
    const path = `${folder}/undo.pipeline.yaml`;
    await writeFile(request, path, PIPELINE);
    await page.goto("/projects");
    await page.getByRole("tree", { name: "Project files" }).getByRole("treeitem", { name: folder, exact: true }).click();
    await page.getByRole("treeitem", { name: "undo.pipeline.yaml", exact: true }).click();

    const canvas = page.getByRole("group", { name: `Canvas of ${path}` });
    await page.getByRole("navigation", { name: "Palette of nodes" }).getByRole("button", { name: "write_to_log" }).click();
    await expect(canvas.getByRole("group", { name: /\(write_to_log\)$/ })).toHaveCount(2);

    await canvas.click({ position: { x: 5, y: 5 } });
    await page.keyboard.press("ControlOrMeta+z");
    await expect(canvas.getByRole("group", { name: /\(write_to_log\)$/ })).toHaveCount(1);
    await expect(page.getByText("Unsaved")).toBeHidden();
    await page.getByRole("button", { name: "Redo" }).click();
    await expect(canvas.getByRole("group", { name: /\(write_to_log\)$/ })).toHaveCount(2);
  });

  /**
   * A link drawn from a step's failure output becomes `kind: error`, drawn
   * red and labelled; `copies:` shows as an `xN` badge on the step.
   */
  test("draws an error link and a copies badge", async ({ page, request, folder }) => {
    const path = `${folder}/styled.pipeline.yaml`;
    await writeFile(request, path, PIPELINE.replace("limit: 1", "limit: 1\n    copies: 2"));
    await page.goto("/projects");
    await page.getByRole("tree", { name: "Project files" }).getByRole("treeitem", { name: folder, exact: true }).click();
    await page.getByRole("treeitem", { name: "styled.pipeline.yaml", exact: true }).click();

    const canvas = page.getByRole("group", { name: `Canvas of ${path}` });
    const gen = canvas.getByRole("group", { name: "gen (generate_records)" });
    await expect(gen.getByText("x2")).toBeVisible();

    await canvas.getByLabel("gen error").dragTo(canvas.getByLabel("log input"));
    const edge = canvas.locator(".react-flow__edge.smeltd-link-error");
    await expect(edge).toHaveCount(1);
    await expect(edge).toContainText("✕ error");

    await page.getByRole("button", { name: /Save/ }).click();
    await expect(page.getByText(`Saved ${path}`)).toBeVisible();
    const saved = await (await request.get(`/api/smeltd/files/${path}`)).text();
    expect(saved).toMatch(/from: gen, to: log, kind: error/);
    expect(saved).toContain("copies: 2");
  });

  /**
   * Selecting a step opens its settings form; typing there (Backspace
   * included) edits the config, not the canvas, and saving writes only that
   * key, comments intact.
   */
  test("edits a step's settings in the properties panel", async ({ page, request, folder }) => {
    const path = `${folder}/config.pipeline.yaml`;
    await writeFile(request, path, PIPELINE.replace("limit: 1", "limit: 1 # how many"));
    await page.goto("/projects");
    await page.getByRole("tree", { name: "Project files" }).getByRole("treeitem", { name: folder, exact: true }).click();
    await page.getByRole("treeitem", { name: "config.pipeline.yaml", exact: true }).click();

    const canvas = page.getByRole("group", { name: `Canvas of ${path}` });
    const panel = page.getByRole("complementary", { name: "Properties" });
    await expect(panel).toContainText("Select a step to edit its settings.");
    await canvas.getByRole("group", { name: "gen (generate_records)" }).click();
    const limit = panel.getByRole("spinbutton", { name: /limit/ });
    await expect(limit).toHaveValue("1");

    await limit.press("Backspace");
    await limit.pressSequentially("7");
    await expect(canvas.getByRole("group", { name: "gen (generate_records)" })).toBeVisible();
    await expect(page.getByText("Unsaved")).toBeVisible();

    await page.getByRole("button", { name: /Save/ }).click();
    await expect(page.getByText(`Saved ${path}`)).toBeVisible();
    const saved = await (await request.get(`/api/smeltd/files/${path}`)).text();
    expect(saved).toContain("    limit: 7 # how many\n");
    expect(saved).toContain("# the steps");
    expect(saved).not.toContain("fields:");
  });
});
