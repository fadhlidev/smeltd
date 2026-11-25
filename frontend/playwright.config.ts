import { defineConfig, devices } from "@playwright/test";

import { ADMIN_STATE } from "./e2e/accounts";

/**
 * End-to-end tests: a real browser against Studio and the smeltd binary
 * running in containers (`make e2e` starts them from compose.e2e.yaml and
 * sets STUDIO_URL). Nothing is mocked, so these prove the proxy, the API and
 * the UI work together. Tests share one project on the backend and change
 * it, so they run one at a time, each on files of its own. The backend asks
 * to sign in: the `setup` project signs in once as the admin and every test
 * (pages and `request`) starts with that session.
 */
export default defineConfig({
  testDir: "./e2e",
  fullyParallel: false,
  workers: 1,
  forbidOnly: Boolean(process.env.CI),
  retries: process.env.CI ? 1 : 0,
  reporter: process.env.CI ? [["list"], ["html", { open: "never" }]] : "list",
  outputDir: "test-results",
  use: {
    baseURL: process.env.STUDIO_URL ?? "http://localhost:3000",
    trace: "retain-on-failure",
    screenshot: "only-on-failure",
  },
  projects: [
    { name: "setup", testMatch: /auth\.setup\.ts$/ },
    {
      name: "chromium",
      use: { ...devices["Desktop Chrome"], storageState: ADMIN_STATE },
      dependencies: ["setup"],
    },
  ],
});
