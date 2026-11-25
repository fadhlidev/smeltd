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

/**
 * A URL the backend reaches from inside its own container: its health
 * check, which takes GET only, so every POST is answered 405. That proves
 * the request went out and came back without a third service in the stack.
 */
const HEALTH = "http://127.0.0.1:8080/healthz";

test.describe("Notifications", () => {
  /**
   * A webhook made in the editor is tested from the dialog (the backend
   * really posts it), saved, sent by the server when a run of its file ends,
   * listed with that outcome, and deleted again.
   */
  test("tests a webhook, sends it when a run ends, then deletes it", async ({ page, request, folder }) => {
    test.setTimeout(120_000);
    const path = `${folder}/ticker.pipeline.yaml`;
    await writeFile(request, path, TICKER);
    try {
      await page.goto("/notifications");
      await page.getByRole("button", { name: "New notification" }).click();
      const dialog = page.getByRole("dialog", { name: "New notification" });
      await dialog.getByLabel("Name", { exact: true }).fill(folder);
      await dialog.getByLabel("URL", { exact: true }).fill(HEALTH);
      await dialog.getByLabel("Succeeded", { exact: true }).check();
      await dialog.getByRole("button", { name: "Advanced" }).click();
      await dialog.getByLabel("Only these files", { exact: true }).fill(path);
      await dialog.getByRole("button", { name: "Send test" }).click();
      await expect(dialog.getByRole("status")).toHaveText("The webhook answered HTTP 405.");
      await dialog.getByRole("button", { name: "Save" }).click();
      await expect(dialog).toBeHidden();

      const row = page.getByRole("row").filter({ hasText: folder });
      await expect(row).toContainText("JSON webhook");
      await expect(row).toContainText("succeeded, failed");
      await expect(row).toContainText("Not sent yet");

      const run = await request.post("/api/smeltd/runs", { data: { path } });
      expect(run.ok(), await run.text()).toBe(true);
      // The list refreshes on its own every 10 s.
      await expect(row).toContainText(/Failed \(succeeded\) · /, { timeout: 60_000 });
      await expect(row.getByText(/Failed \(succeeded\)/)).toHaveAttribute("title", "The webhook answered HTTP 405.");

      await row.getByRole("button", { name: `Delete ${folder}` }).click();
      await page.getByRole("alertdialog").getByRole("button", { name: "Delete" }).click();
      await expect(row).toBeHidden();
    } finally {
      await request.delete(`/api/smeltd/notifications/${folder}`, { headers: { "If-Match": "*" } });
    }
  });
});
