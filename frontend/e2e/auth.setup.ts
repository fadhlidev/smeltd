import { expect, test as setup } from "@playwright/test";

import { ADMIN, ADMIN_STATE, PASSWORD } from "./accounts";

/** Signs in as the admin through the sign-in page and keeps the session for every test. */
setup("sign in as the admin", async ({ page }) => {
  await page.goto("/projects");
  await expect(page).toHaveURL(/\/login\?next=%2Fprojects$/);
  await page.getByLabel("User name").fill(ADMIN);
  await page.getByLabel("Password").fill(PASSWORD);
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByRole("heading", { level: 1, name: "Projects" })).toBeVisible();
  await page.context().storageState({ path: ADMIN_STATE });
});
