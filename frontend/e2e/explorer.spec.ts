import { expect, fileTree, projectPaths, row, test, writeFile } from "./fixtures";

test.describe("Project explorer", () => {
  /** The project made by `smeltd init` shows up, and a definition opens in a tab on its canvas. */
  test("lists the project and opens a file in a tab", async ({ page }) => {
    await page.goto("/projects");
    await expect(row(page, "smeltd.yaml")).toBeVisible();
    await row(page, "pipelines").click();
    await row(page, "hello.pipeline.yaml").click();

    await expect(page.getByRole("tab", { name: "hello.pipeline.yaml" })).toHaveAttribute("aria-selected", "true");
    const canvas = page.getByRole("group", { name: "Canvas of pipelines/hello.pipeline.yaml" });
    await expect(canvas.getByRole("group", { name: "gen (generate_records)" })).toBeVisible();

    await page.getByRole("button", { name: "Close hello.pipeline.yaml" }).click();
    await expect(page.getByRole("tab", { name: "hello.pipeline.yaml" })).toHaveCount(0);
  });

  /** A file made in the dialog is written on the backend (with its folder) and opened. */
  test("creates a file in a new folder", async ({ page, request, folder }) => {
    await page.goto("/projects");
    await page.getByRole("button", { name: "New file" }).click();
    const dialog = page.getByRole("dialog", { name: "New file" });
    await dialog.getByLabel("File path").fill(`${folder}/daily.pipeline.yaml`);
    await dialog.getByRole("button", { name: "Create" }).click();

    await expect(dialog).toBeHidden();
    await expect(page.getByRole("tab", { name: "daily.pipeline.yaml" })).toBeVisible();
    await row(page, folder).click();
    await expect(row(page, "daily.pipeline.yaml")).toBeVisible();
    expect(await projectPaths(request)).toContain(`${folder}/daily.pipeline.yaml`);
  });

  /** The server refuses a path that is taken, and the toast says why; nothing is overwritten. */
  test("reports a file that already exists", async ({ page, request, folder }) => {
    await writeFile(request, `${folder}/taken.yaml`, "kept: true\n");
    await page.goto("/projects");
    await page.getByRole("button", { name: "New file" }).click();
    const dialog = page.getByRole("dialog", { name: "New file" });
    await dialog.getByLabel("File path").fill(`${folder}/taken.yaml`);
    await dialog.getByRole("button", { name: "Create" }).click();

    await expect(page.getByText(`"${folder}/taken.yaml" already exists.`)).toBeVisible();
    const res = await request.get(`/api/smeltd/files/${folder}/taken.yaml`);
    expect(await res.text()).toBe("kept: true\n");
  });

  /** F2 renames in place; the open tab follows the new name. */
  test("renames a file with F2 and keeps its tab", async ({ page, request, folder }) => {
    await writeFile(request, `${folder}/old.yaml`, "a: 1\n");
    await page.goto("/projects");
    await row(page, folder).click();
    await row(page, "old.yaml").click();
    await expect(page.getByRole("tab", { name: "old.yaml" })).toBeVisible();

    await row(page, "old.yaml").press("F2");
    const field = page.getByLabel("New name for old.yaml");
    await field.fill("new.yaml");
    await field.press("Enter");

    await expect(row(page, "new.yaml")).toBeVisible();
    await expect(page.getByRole("tab", { name: "new.yaml" })).toBeVisible();
    await expect(page.getByLabel(`Content of ${folder}/new.yaml`)).toContainText("a: 1");
    const paths = await projectPaths(request);
    expect(paths).toContain(`${folder}/new.yaml`);
    expect(paths).not.toContain(`${folder}/old.yaml`);
  });

  /** A folder deleted from its row menu goes with its files, after a confirmation. */
  test("deletes a folder from the row menu", async ({ page, request, folder }) => {
    await writeFile(request, `${folder}/one.yaml`, "");
    await writeFile(request, `${folder}/two.yaml`, "");
    await page.goto("/projects");
    await row(page, folder).hover();
    await page.getByRole("button", { name: `Actions for ${folder}` }).click();
    await page.getByRole("menuitem", { name: "Delete" }).click();

    const confirm = page.getByRole("alertdialog", { name: `Delete ${folder}?` });
    await expect(confirm).toContainText("every file in it");
    await confirm.getByRole("button", { name: "Delete" }).click();

    // The open dialog hides the page from the accessibility tree, so wait for it to close first.
    await expect(confirm).toBeHidden();
    await expect(row(page, "smeltd.yaml")).toBeVisible();
    await expect(row(page, folder)).toHaveCount(0);
    await expect
      .poll(async () => (await projectPaths(request)).filter((p) => p === folder || p.startsWith(`${folder}/`)))
      .toEqual([]);
  });

  /** Typing in the search keeps matching names and the folders leading to them. */
  test("filters the tree by name", async ({ page, request, folder }) => {
    await writeFile(request, `${folder}/deep/needle.yaml`, "");
    await page.goto("/projects");
    await page.getByRole("searchbox", { name: "Search files" }).fill("needle");

    await expect(row(page, "needle.yaml")).toBeVisible();
    await expect(row(page, "deep")).toBeVisible();
    await expect(row(page, "smeltd.yaml")).toHaveCount(0);

    await page.getByRole("searchbox", { name: "Search files" }).fill("no-such-name");
    await expect(page.getByText("No match")).toBeVisible();
    await expect(fileTree(page)).toHaveCount(0);
  });
});
