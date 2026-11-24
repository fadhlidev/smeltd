import { expect, test, writeFile } from "./fixtures";

/** Five records into the log. */
const TICKER = `apiVersion: smeltd/v1
kind: Pipeline
name: ticker
nodes:
  - id: gen
    type: generate_records
    limit: 5
  - id: log
    type: write_to_log
links:
  - { from: gen, to: log }
`;

test.describe("Schedules", () => {
  /**
   * A schedule made in the editor is saved, listed with its next fire, fired
   * by the server's scheduler on the minute, and deleted again.
   */
  test("creates a schedule the server fires, then deletes it", async ({ page, request, folder }) => {
    test.setTimeout(180_000);
    const path = `${folder}/ticker.pipeline.yaml`;
    await writeFile(request, path, TICKER);
    try {
      await page.goto("/schedules");
      await page.getByRole("button", { name: "New schedule" }).click();
      const dialog = page.getByRole("dialog", { name: "New schedule" });
      await dialog.getByLabel("Name", { exact: true }).fill(folder);
      await dialog.getByLabel("Runs", { exact: true }).selectOption(path);
      await dialog.getByLabel("Cron pattern", { exact: true }).fill("* * * * *");
      await expect(dialog.getByText("Every minute")).toBeVisible();
      await expect(dialog.getByRole("list", { name: "Next runs" }).getByRole("listitem")).toHaveCount(5);
      await dialog.getByRole("button", { name: "Save" }).click();
      await expect(dialog).toBeHidden();

      const row = page.getByRole("row").filter({ hasText: folder });
      await expect(row).toContainText(path);
      await expect(row).toContainText("Not fired yet");
      // The scheduler counts from its first look, so the fire after the next minute starts a run.
      await expect(row).toContainText(/Started · /, { timeout: 150_000 });

      await row.getByRole("button", { name: `Delete ${folder}` }).click();
      await page.getByRole("alertdialog").getByRole("button", { name: "Delete" }).click();
      await expect(row).toBeHidden();
    } finally {
      await request.delete(`/api/smeltd/schedules/${folder}`, { headers: { "If-Match": "*" } });
    }
  });
});
