import { expect, test } from "@playwright/test";

import { ADMIN, PASSWORD, VIEWER } from "./accounts";

/** Fills the sign-in form and sends it. */
async function signIn(page: import("@playwright/test").Page, user: string, password: string) {
  await page.getByLabel("User name").fill(user);
  await page.getByLabel("Password").fill(password);
  await page.getByRole("button", { name: "Sign in" }).click();
}

test.describe("Sign-in", () => {
  // These start signed out, with sessions of their own (signing out here must not end the shared one).
  test.use({ storageState: { cookies: [], origins: [] } });

  /** Every page and the API want a session; the token never reaches page scripts. */
  test("guards the pages and the API, and keeps the session out of page scripts", async ({ page, request }) => {
    expect((await request.get("/api/smeltd/runs")).status()).toBe(401);
    expect((await request.get("/api/smeltd/version")).ok()).toBe(true);

    await page.goto("/schedules");
    await expect(page).toHaveURL(/\/login\?next=%2Fschedules$/);
    await signIn(page, ADMIN, "not-the-password");
    // Next's route announcer is an (empty) alert too: pick ours by its text.
    await expect(page.getByRole("alert").filter({ hasText: "Wrong user name or password." })).toBeVisible();

    await signIn(page, ADMIN, PASSWORD);
    await expect(page).toHaveURL(/\/schedules$/);
    await expect(page.getByRole("heading", { level: 1, name: "Schedules" })).toBeVisible();
    await expect(page.getByRole("button", { name: "New schedule" })).toBeVisible();

    const cookie = (await page.context().cookies()).find((c) => c.name === "smeltd_session");
    expect(cookie?.httpOnly).toBe(true);
    expect(cookie?.sameSite).toBe("Strict");
    expect(await page.evaluate(() => document.cookie)).not.toContain("smeltd_session");
  });

  /** A viewer sees everything but the buttons that change things, and the backend refuses changes too. */
  test("lets a viewer look but not change", async ({ page }) => {
    await page.goto("/login");
    await signIn(page, VIEWER, PASSWORD);
    // Signed in once the page it goes to shows; navigating sooner would cancel the sign-in.
    await expect(page.getByRole("heading", { level: 1, name: "Projects" })).toBeVisible();
    await page.goto("/schedules");
    await expect(page.getByRole("heading", { level: 1, name: "Schedules" })).toBeVisible();
    await expect(page.getByRole("button", { name: "Account" })).toContainText(VIEWER);
    await expect(page.getByRole("button", { name: "New schedule" })).toBeHidden();

    const refused = await page.request.put("/api/smeltd/schedules/nope", {
      data: { path: "x.pipeline.yaml", cron: "@daily" },
    });
    expect(refused.status()).toBe(403);
  });

  /** Signing out ends the session: the old cookie no longer opens anything. */
  test("signs out", async ({ page }) => {
    await page.goto("/login");
    await signIn(page, ADMIN, PASSWORD);
    await expect(page.getByRole("heading", { level: 1, name: "Projects" })).toBeVisible();
    const before = await page.context().cookies();

    await page.getByRole("button", { name: "Account" }).click();
    await page.getByRole("menuitem", { name: "Sign out" }).click();
    await expect(page).toHaveURL(/\/login$/);
    expect((await page.context().cookies()).find((c) => c.name === "smeltd_session")).toBeUndefined();

    await page.context().addCookies(before);
    expect((await page.request.get("/api/smeltd/runs")).status()).toBe(401);
  });
});
