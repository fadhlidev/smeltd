import { expect, test, writeFile } from "./fixtures";

/** A pipeline of three records whose count comes from the `ROWS` parameter. */
const COUNTED = `apiVersion: smeltd/v1
kind: Pipeline
name: history
params:
  ROWS: { type: integer, required: true }
nodes:
  - id: gen
    type: generate_records
    limit: \${ROWS}
  - id: log
    type: write_to_log
links:
  - { from: gen, to: log }
`;

test.describe("Run history", () => {
  /** A run of a file shows in the history under its file, opens with what each step did, and reruns with the same values. */
  test("finds a run by its file, opens it and runs it again", async ({ page, request, folder }) => {
    const path = `${folder}/history.pipeline.yaml`;
    await writeFile(request, path, COUNTED);
    const started = await request.post("/api/smeltd/runs", { data: { path, params: { ROWS: 3 } } });
    expect(started.ok(), await started.text()).toBe(true);
    const { run_id } = (await started.json()) as { run_id: string };

    await page.goto("/runs");
    await expect(page.getByRole("heading", { level: 1, name: "Runs" })).toBeVisible();
    await page.getByLabel("File", { exact: true }).selectOption(path);
    await expect.poll(() => new URL(page.url()).searchParams.get("path")).toBe(path);
    const rows = page.getByRole("table", { name: "Runs" }).getByRole("row");
    await expect(rows).toHaveCount(2);
    await expect(rows.nth(1).getByRole("status", { name: /^Succeeded/ })).toBeVisible({ timeout: 30_000 });
    await expect(rows.nth(1)).toContainText("By hand");

    await rows.nth(1).getByRole("link", { name: "history" }).click();
    await expect.poll(() => new URL(page.url()).searchParams.get("run")).toBe(run_id);
    const steps = page.getByRole("table", { name: "Steps" });
    await expect(steps.getByRole("row")).toHaveCount(3);
    await expect(steps.getByRole("row", { name: /^gen / })).toContainText("3");

    await page.getByRole("tab", { name: "Asked with" }).click();
    await expect(page.getByText("${ROWS}")).toBeVisible();

    await page.getByRole("button", { name: /Rerun/ }).click();
    await expect.poll(() => new URL(page.url()).searchParams.get("run")).not.toBe(run_id);
    await expect(page.getByRole("status", { name: /^Succeeded/ })).toBeVisible({ timeout: 30_000 });
    await page.getByRole("tab", { name: "Asked with" }).click();
    await expect(page.getByText("Rerun of")).toBeVisible();
    await expect(page.getByText(run_id, { exact: true })).toBeVisible();

    // Back to the list under the same filter: both runs of the file, newest first.
    await page.getByRole("link", { name: /All runs/ }).click();
    await expect(rows).toHaveCount(3);
  });
});
