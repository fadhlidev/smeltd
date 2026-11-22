"use client";

import type { ItemInstance } from "@headless-tree/core";
import { ChevronRight, FileText, Folder, FolderOpen } from "lucide-react";

import { cn } from "@/lib/utils";

import { RowMenu } from "./row-menu";
import type { TreeNode } from "./tree";

/** One row of the file tree, and what its menu can ask for. */
export type TreeRowProps = {
  /** The headless-tree item: its props carry role, focus and click handling. */
  item: ItemInstance<TreeNode>;
  /** This is the file showing in the editor. */
  active: boolean;
  /** Delete this entry (to be confirmed). */
  onDelete: (node: TreeNode) => void;
  /** New file inside the folder `folder`. */
  onNewFile: (folder: string) => void;
};

/**
 * A file or folder row: indent per level, chevron and icon, the name (or the
 * rename field while renaming) and a menu of actions shown on hover.
 */
export function TreeRow({ item, active, onDelete, onNewFile }: TreeRowProps) {
  const node = item.getItemData();
  const open = item.isExpanded();
  const Icon = node.folder ? (open ? FolderOpen : Folder) : FileText;
  return (
    <div
      {...item.getProps()}
      data-active={active || undefined}
      className="group flex h-7 cursor-default items-center gap-1 rounded-md px-1.5 text-sm outline-none hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring data-active:bg-accent data-active:font-medium"
    >
      {Array.from({ length: item.getItemMeta().level }, (_, i) => (
        <span key={i} aria-hidden className="w-3 shrink-0" />
      ))}
      {node.folder ? (
        <ChevronRight aria-hidden className={cn("size-3.5 shrink-0 transition-transform", open && "rotate-90")} />
      ) : (
        <span aria-hidden className="w-3.5 shrink-0" />
      )}
      <Icon aria-hidden className="size-4 shrink-0 text-muted-foreground" />
      {item.isRenaming() ? (
        <input
          {...item.getRenameInputProps()}
          aria-label={`New name for ${node.name}`}
          onClick={(e) => e.stopPropagation()}
          className="h-6 min-w-0 flex-1 rounded-sm border bg-background px-1 text-sm outline-none focus-visible:ring-2 focus-visible:ring-ring"
        />
      ) : (
        <span className="truncate">{node.name}</span>
      )}
      <RowMenu
        node={node}
        onRename={() => item.startRenaming()}
        onDelete={() => onDelete(node)}
        onNewFile={() => onNewFile(node.path)}
      />
    </div>
  );
}
