"use client";

import { hotkeysCoreFeature, renamingFeature, syncDataLoaderFeature, type ItemInstance } from "@headless-tree/core";
import { useTree } from "@headless-tree/react";
import { useEffect, useState } from "react";

import { ROOT_ID } from "./paths";
import { TreeRow } from "./tree-row";
import { nodeAt, type TreeNode, type TreeSearch } from "./tree";

/** What the tree shows and what it asks its owner to do. */
export type FileTreeProps = {
  /** The project's entries by path, from {@link buildTree}. */
  nodes: ReadonlyMap<string, TreeNode>;
  /** While searching: what stays visible and which folders open. */
  search: TreeSearch | null;
  /** Path of the file showing in the editor, highlighted. */
  active: string | null;
  /** Open the file `path` in a tab. */
  onOpen: (path: string) => void;
  /** The user typed `name` as the new name of `node`. */
  onRename: (node: TreeNode, name: string) => void;
  /** The user asked to delete `node` (to be confirmed). */
  onDelete: (node: TreeNode) => void;
  /** The user asked for a new file inside the folder `folder`. */
  onNewFile: (folder: string) => void;
};

/** Opens a file, or opens or closes a folder: what Enter and a click do. */
function activate(item: ItemInstance<TreeNode>) {
  if (!item.isFolder()) item.primaryAction();
  else if (item.isExpanded()) item.collapse();
  else item.expand();
}

/**
 * The project's files as an accessible tree (arrow keys move and open
 * folders, Enter opens, F2 renames, Delete deletes). Behaviour comes from
 * headless-tree; this only renders rows. While searching, the folders leading
 * to matches are forced open.
 */
export function FileTree({ nodes, search, active, onOpen, onRename, onDelete, onNewFile }: FileTreeProps) {
  const [expanded, setExpanded] = useState<string[]>([]);
  const tree = useTree<TreeNode>({
    rootItemId: ROOT_ID,
    state: { expandedItems: search ? search.folders : expanded },
    setExpandedItems: setExpanded,
    getItemName: (item) => item.getItemData().name,
    isItemFolder: (item) => item.getItemData().folder,
    dataLoader: {
      getItem: (id) => nodeAt(nodes, id),
      getChildren: (id) => nodeAt(nodes, id).children.filter((c) => !search || search.visible.has(c)),
    },
    // headless-tree fires the primary action for folders too; only files open in a tab.
    onPrimaryAction: (item) => {
      if (!item.isFolder()) onOpen(item.getId());
    },
    onRename: (item, value) => onRename(item.getItemData(), value),
    hotkeys: {
      customActivate: { hotkey: "Enter", handler: (_, t) => activate(t.getFocusedItem()) },
      customDelete: { hotkey: "Delete", handler: (_, t) => onDelete(t.getFocusedItem().getItemData()) },
    },
    features: [syncDataLoaderFeature, hotkeysCoreFeature, renamingFeature],
  });
  // The data lives outside the tree, so its cached item list must be rebuilt when it changes.
  useEffect(() => tree.rebuildTree(), [tree, nodes, search]);

  return (
    <div {...tree.getContainerProps("Project files")} className="flex flex-col gap-px p-1 outline-none">
      {tree.getItems().map((item) => (
        <TreeRow
          key={item.getKey()}
          item={item}
          active={item.getId() === active}
          onDelete={onDelete}
          onNewFile={onNewFile}
        />
      ))}
    </div>
  );
}
