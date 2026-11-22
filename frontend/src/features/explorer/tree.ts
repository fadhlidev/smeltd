import type { Schema } from "@/lib/smeltd/api";

import { ROOT_ID, baseName, parentPath } from "./paths";

/** One entry of `GET /files`. */
export type FileEntry = Schema<"Entry">;

/** A file or folder as the tree shows it. */
export type TreeNode = {
  /** Project-relative path, also the tree item id ({@link ROOT_ID} for the root). */
  path: string;
  /** Last part of the path; empty for the root. */
  name: string;
  /** Can be expanded. */
  folder: boolean;
  /** Paths of the children: folders first, then by name. */
  children: string[];
};

/** Folders before files, then names in natural order (`a2` before `a10`). */
function byFolderThenName(a: TreeNode, b: TreeNode): number {
  if (a.folder !== b.folder) return a.folder ? -1 : 1;
  return a.name.localeCompare(b.name, undefined, { numeric: true });
}

/**
 * Indexes the flat `GET /files` list into nodes by path, with each folder's
 * children sorted. An entry whose folder is missing from the list hangs off
 * the root rather than vanishing.
 */
export function buildTree(entries: readonly FileEntry[]): Map<string, TreeNode> {
  const root: TreeNode = { path: ROOT_ID, name: "", folder: true, children: [] };
  const nodes = new Map<string, TreeNode>([[ROOT_ID, root]]);
  for (const e of entries) {
    nodes.set(e.path, { path: e.path, name: baseName(e.path), folder: e.kind === "folder", children: [] });
  }
  for (const e of entries) (nodes.get(parentPath(e.path)) ?? root).children.push(e.path);
  for (const node of nodes.values()) {
    node.children.sort((a, b) => byFolderThenName(nodes.get(a) ?? root, nodes.get(b) ?? root));
  }
  return nodes;
}

/** Search result: which paths stay visible and which folders open to show them. */
export type TreeSearch = { visible: Set<string>; folders: string[] };

/**
 * Entries whose name contains `query` (any case), with the folders leading to
 * them, so a match deep down shows without opening folders by hand. `null`
 * for a blank query: show everything.
 */
export function searchTree(nodes: ReadonlyMap<string, TreeNode>, query: string): TreeSearch | null {
  const q = query.trim().toLowerCase();
  if (!q) return null;
  const visible = new Set<string>();
  const folders = new Set<string>();
  for (const node of nodes.values()) {
    if (node.path === ROOT_ID || !node.name.toLowerCase().includes(q)) continue;
    visible.add(node.path);
    for (let p = parentPath(node.path); p !== ROOT_ID; p = parentPath(p)) {
      visible.add(p);
      folders.add(p);
    }
  }
  return { visible, folders: [...folders] };
}

/** The node at `path`, or a childless file stand-in when the tree no longer has it. */
export function nodeAt(nodes: ReadonlyMap<string, TreeNode>, path: string): TreeNode {
  return nodes.get(path) ?? { path, name: baseName(path), folder: false, children: [] };
}
