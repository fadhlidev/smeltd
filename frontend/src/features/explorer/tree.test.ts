import { describe, expect, it } from "vitest";

import { ROOT_ID } from "./paths";
import { buildTree, nodeAt, searchTree, type FileEntry } from "./tree";

/** A small project: two folders, nested files, numbers that sort naturally. */
const ENTRIES: FileEntry[] = [
  { path: "pipelines", kind: "folder" },
  { path: "pipelines/a10.pipeline.yaml", kind: "file", size: 3 },
  { path: "pipelines/a2.pipeline.yaml", kind: "file", size: 3 },
  { path: "pipelines/sub", kind: "folder" },
  { path: "pipelines/sub/deep.yaml", kind: "file", size: 1 },
  { path: "smeltd.yaml", kind: "file", size: 9 },
  { path: "workflows", kind: "folder" },
];

describe("buildTree", () => {
  it("puts folders first, then names in natural order", () => {
    const nodes = buildTree(ENTRIES);
    expect(nodes.get(ROOT_ID)?.children).toEqual(["pipelines", "workflows", "smeltd.yaml"]);
    expect(nodes.get("pipelines")?.children).toEqual([
      "pipelines/sub",
      "pipelines/a2.pipeline.yaml",
      "pipelines/a10.pipeline.yaml",
    ]);
  });

  it("names nodes and marks folders", () => {
    const nodes = buildTree(ENTRIES);
    expect(nodes.get("pipelines/sub/deep.yaml")).toEqual({
      path: "pipelines/sub/deep.yaml",
      name: "deep.yaml",
      folder: false,
      children: [],
    });
    expect(nodes.get("workflows")?.folder).toBe(true);
  });

  it("gives an empty project just the root", () => {
    const nodes = buildTree([]);
    expect([...nodes.keys()]).toEqual([ROOT_ID]);
    expect(nodes.get(ROOT_ID)?.children).toEqual([]);
  });

  it("hangs entries whose folder isn't listed off the root", () => {
    expect(buildTree([{ path: "lost/x.yaml", kind: "file" }]).get(ROOT_ID)?.children).toEqual(["lost/x.yaml"]);
  });
});

describe("nodeAt", () => {
  it("returns the node, or a childless file for a path that is gone", () => {
    const nodes = buildTree(ENTRIES);
    expect(nodeAt(nodes, "workflows").folder).toBe(true);
    expect(nodeAt(nodes, "gone/x.yaml")).toEqual({ path: "gone/x.yaml", name: "x.yaml", folder: false, children: [] });
  });
});

describe("searchTree", () => {
  const nodes = buildTree(ENTRIES);

  it("is off for a blank query", () => {
    expect(searchTree(nodes, "  ")).toBeNull();
  });

  it("keeps matches and the folders leading to them, opening those folders", () => {
    const found = searchTree(nodes, "DEEP");
    expect(found && [...found.visible].sort()).toEqual(["pipelines", "pipelines/sub", "pipelines/sub/deep.yaml"]);
    expect(found?.folders.sort()).toEqual(["pipelines", "pipelines/sub"]);
  });

  it("matches folders by name too, without opening them", () => {
    const found = searchTree(nodes, "workflows");
    expect(found && [...found.visible]).toEqual(["workflows"]);
    expect(found?.folders).toEqual([]);
  });

  it("finds nothing for a name nobody has", () => {
    expect(searchTree(nodes, "zzz")?.visible.size).toBe(0);
  });
});
