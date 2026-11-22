import { expect, test as base, type APIRequestContext, type Locator, type Page } from "@playwright/test";

import type { Answer } from "../src/lib/smeltd/api";

/** Studio's proxy to the smeltd API, as the browser sees it. */
const API = "/api/smeltd";

/**
 * The project's files right now, read through Studio's proxy: what the
 * backend really holds, independent of what the page shows.
 */
export async function projectPaths(request: APIRequestContext): Promise<string[]> {
  const res = await request.get(`${API}/files`);
  expect(res.ok()).toBe(true);
  const body = (await res.json()) as Answer<"/files", "get">;
  return body.files.map((f) => f.path);
}

/** Writes `content` to `path` in the project (missing folders made too), through the proxy. */
export async function writeFile(request: APIRequestContext, path: string, content: string): Promise<void> {
  const res = await request.put(`${API}/files/${path}`, {
    headers: { "Content-Type": "application/octet-stream", "If-None-Match": "*" },
    data: content,
  });
  expect(res.ok(), await res.text()).toBe(true);
}

/** Deletes the folder `path` and everything in it, if it is there. */
export async function removeFolder(request: APIRequestContext, path: string): Promise<void> {
  const res = await request.delete(`${API}/files/${path}?recursive=true`);
  expect([200, 204, 404]).toContain(res.status());
}

/** The explorer's tree. */
export function fileTree(page: Page): Locator {
  return page.getByRole("tree", { name: "Project files" });
}

/** The tree row named `name` (rows are labelled by the file or folder name). */
export function row(page: Page, name: string): Locator {
  return fileTree(page).getByRole("treeitem", { name, exact: true });
}

/**
 * Per-test fixture: `folder` is a folder name no other test uses. It is
 * removed after the test, so a failed test leaves nothing behind for the next.
 */
export const test = base.extend<{ folder: string }>({
  // Named `provide`, not `use`: the React hooks lint takes `use(...)` for a hook call.
  folder: async ({ request }, provide, info) => {
    const folder = `e2e-${info.testId.slice(0, 8)}-${Date.now().toString(36)}`;
    await provide(folder);
    await removeFolder(request, folder);
  },
});

export { expect };
