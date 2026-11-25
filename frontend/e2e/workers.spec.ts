import { expect, test } from "./fixtures";

/** Five generated records into a step that drops them. */
const QUIET = `apiVersion: smeltd/v1
kind: Pipeline
name: on-worker
nodes:
  - id: gen
    type: generate_records
    limit: 5
  - id: out
    type: dummy
links:
  - { from: gen, to: out }
`;

test.describe("Workers", () => {
  /** A run labeled `e2e` goes to the e2e stack's worker, ends there, and its page names the worker and labels. */
  test("runs a labeled run on the worker", async ({ page, request }) => {
    await expect
      .poll(async () => JSON.stringify(await (await request.get("/api/smeltd/workers")).json()), { timeout: 30_000 })
      .toContain("e2e-worker");

    const started = await request.post("/api/smeltd/runs", { data: { definition: QUIET, labels: ["e2e"] } });
    expect(started.ok(), await started.text()).toBe(true);
    const { run_id } = (await started.json()) as { run_id: string };

    await page.goto(`/runs?run=${run_id}`);
    await expect(page.getByRole("status", { name: /^Succeeded/ })).toBeVisible({ timeout: 30_000 });
    const steps = page.getByRole("table", { name: "Steps" });
    await expect(steps.getByRole("row", { name: /^gen / })).toContainText("5");
    await page.getByRole("tab", { name: "Asked with" }).click();
    await expect(page.getByText("e2e-worker", { exact: true })).toBeVisible();
    await expect(page.getByText("Labels", { exact: true })).toBeVisible();
  });
});
