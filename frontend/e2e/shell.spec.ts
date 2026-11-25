import { expect, test } from "@playwright/test";

test.describe("Studio shell", () => {
  /** The root has no page of its own: it lands on the project list. */
  test("opens on the Projects page", async ({ page }) => {
    await page.goto("/");
    await expect(page).toHaveURL(/\/projects$/);
    await expect(page.getByRole("heading", { level: 1, name: "Projects" })).toBeVisible();
  });

  /** The badge comes from the real binary through the server, so it proves Studio reaches the engine. */
  test("shows the engine version in the status badge", async ({ page }) => {
    await page.goto("/projects");
    await expect(page.getByRole("status").filter({ hasText: /^smeltd \d+\.\d+\.\d+/ })).toBeVisible();
  });

  /** Every sidebar entry leads to its page and its heading. */
  test("navigates with the sidebar", async ({ page }) => {
    await page.goto("/projects");
    for (const label of ["Runs", "Schedules", "Notifications", "Connections", "Settings", "Projects"]) {
      await page.getByRole("link", { name: label }).click();
      await expect(page.getByRole("heading", { level: 1, name: label })).toBeVisible();
    }
  });

  /** ⌘K / Ctrl+K opens the palette; picking an area goes there. */
  test("goes to an area from the command palette", async ({ page }) => {
    await page.goto("/projects");
    // The hotkey listener exists once React hydrates; the file tree loading client-side shows it has.
    await expect(page.getByRole("tree", { name: "Project files" })).toBeVisible();
    await page.keyboard.press("ControlOrMeta+k");
    const palette = page.getByRole("dialog", { name: "Commands" });
    await palette.getByPlaceholder("Search").fill("runs");
    await palette.getByRole("option", { name: "Runs" }).click();
    await expect(palette).toBeHidden();
    await expect(page).toHaveURL(/\/runs$/);
  });

  /** The theme picked in the sidebar is applied to the page and kept across a reload. */
  test("switches and keeps the theme", async ({ page }) => {
    await page.goto("/projects");
    await page.getByRole("button", { name: "Theme" }).click();
    await page.getByRole("menuitemradio", { name: "Dark" }).click();
    await expect(page.locator("html")).toHaveClass(/\bdark\b/);
    await page.reload();
    await expect(page.locator("html")).toHaveClass(/\bdark\b/);

    await page.getByRole("button", { name: "Theme" }).click();
    await page.getByRole("menuitemradio", { name: "Light" }).click();
    await expect(page.locator("html")).not.toHaveClass(/\bdark\b/);
  });
});
