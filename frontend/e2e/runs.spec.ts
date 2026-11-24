import { expect, test, writeFile } from "./fixtures";

/** A pipeline whose record count is a required run parameter. */
const COUNTED = `apiVersion: smeltd/v1
kind: Pipeline
name: counted
params:
  ROWS: { type: integer, required: true, description: How many records }
nodes:
  - id: gen
    type: generate_records
    limit: \${ROWS}
  - id: log
    type: write_to_log
links:
  - { from: gen, to: log }
layout:
  gen: [40, 80]
  log: [360, 80]
`;

/** Three people, one over 100, into a step that drops them. */
const PEOPLE = `apiVersion: smeltd/v1
kind: Pipeline
name: people
nodes:
  - id: grid
    type: data_grid
    fields: [{ name: name }, { name: age, type: integer }]
    rows: [[ann, 30], [bob, 120], [cy, 40]]
  - id: keep
    type: dummy
links:
  - { from: grid, to: keep }
layout:
  grid: [40, 80]
  keep: [360, 80]
`;

test.describe("Running from the editor", () => {
  /** Run asks for the required parameter, then the engine runs the file and the editor shows how it ended. */
  test("runs the open file with a parameter and shows the outcome", async ({ page, request, folder }) => {
    const path = `${folder}/counted.pipeline.yaml`;
    await writeFile(request, path, COUNTED);
    await page.goto("/projects");
    await page.getByRole("tree", { name: "Project files" }).getByRole("treeitem", { name: folder, exact: true }).click();
    await page.getByRole("treeitem", { name: "counted.pipeline.yaml", exact: true }).click();

    await page.getByRole("button", { name: "Run", exact: true }).click();
    const dialog = page.getByRole("dialog", { name: "Run" });
    await expect(dialog.getByText("How many records")).toBeVisible();
    await expect(dialog.getByRole("button", { name: "Run" })).toBeDisabled();
    await dialog.getByLabel(/^ROWS/).fill("3");
    await dialog.getByRole("button", { name: "Run" }).click();

    await expect(page.getByRole("status", { name: /^Succeeded/ })).toBeVisible({ timeout: 30_000 });
    // Each step shows its counters from the run (the log sink passes nothing on).
    await expect(page.getByRole("status", { name: "succeeded: 0 in, 3 out, 0 rejected" })).toBeVisible();
    await expect(page.getByRole("status", { name: "succeeded: 3 in, 0 out, 0 rejected" })).toBeVisible();

    // The run's log, read back from the server once it ended; the sink logged each record.
    await page.getByRole("button", { name: "Output", exact: true }).click();
    const output = page.getByRole("region", { name: "Run output" });
    await expect(output.getByText(/^\d+ of \d+ lines$/)).toBeVisible();
    await output.getByLabel("Step").selectOption("log");
    await expect(output.getByText(/^3 of \d+ lines$/)).toBeVisible();

    // A preview runs what feeds the step, with the same parameter, and shows its first records.
    await output.getByRole("tab", { name: "Preview" }).click();
    await output.getByLabel("Step").selectOption("gen");
    await output.getByRole("button", { name: "Preview" }).click();
    await expect(output.getByText("3 records from gen")).toBeVisible({ timeout: 30_000 });
    await expect(output.getByRole("table", { name: "Preview of gen" }).getByRole("row")).toHaveCount(4);

    // Right-clicking a step previews it straight away.
    await page.getByRole("group", { name: /^gen / }).getByText("gen", { exact: true }).click({ button: "right" });
    await page.getByRole("menuitem", { name: "Preview rejected records" }).click();
    await expect(output.getByText("No rejected records from gen.")).toBeVisible({ timeout: 30_000 });

    const runs = await request.get("/api/smeltd/runs");
    expect(runs.ok()).toBe(true);
    expect(JSON.stringify(await runs.json())).toContain("counted");
  });

  /** A breakpoint pauses the run on the matching record, shows it, and Resume lets the run finish. */
  test("pauses at a breakpoint and resumes", async ({ page, request, folder }) => {
    const path = `${folder}/people.pipeline.yaml`;
    await writeFile(request, path, PEOPLE);
    await page.goto("/projects");
    await page.getByRole("tree", { name: "Project files" }).getByRole("treeitem", { name: folder, exact: true }).click();
    await page.getByRole("treeitem", { name: "people.pipeline.yaml", exact: true }).click();

    await page.getByRole("group", { name: /^grid / }).getByText("grid", { exact: true }).click({ button: "right" });
    await page.getByRole("menuitem", { name: "Add breakpoint…" }).click();
    const dialog = page.getByRole("dialog", { name: "Breakpoint on grid" });
    await dialog.getByLabel("Field").fill("age");
    await dialog.getByLabel("Test").selectOption("gt");
    await dialog.getByLabel("Value").fill("100");
    await dialog.getByRole("button", { name: "Set breakpoint" }).click();
    await expect(page.getByRole("img", { name: "Breakpoint on grid: age > 100" })).toBeVisible();

    await page.getByRole("button", { name: "Run", exact: true }).click();
    await expect(page.getByRole("status", { name: "Paused: at grid" })).toBeVisible({ timeout: 30_000 });
    const output = page.getByRole("region", { name: "Run output" });
    await expect(output.getByText(/Paused at grid: 1 matching record/)).toBeVisible();
    await expect(output.getByRole("table", { name: "Records at grid" }).getByText("bob", { exact: true })).toBeVisible();

    await output.getByRole("button", { name: "Resume" }).click();
    await expect(page.getByRole("status", { name: /^Succeeded/ })).toBeVisible({ timeout: 30_000 });
    await expect(page.getByRole("status", { name: "succeeded: 3 in, 0 out, 0 rejected" })).toBeVisible();
  });
});
