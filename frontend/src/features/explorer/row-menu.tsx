"use client";

import { FilePlus, MoreHorizontal, Pencil, Trash2 } from "lucide-react";

import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

import type { TreeNode } from "./tree";

/** The entry a menu acts on and its three actions. */
export type RowMenuProps = {
  /** The file or folder of the row. */
  node: TreeNode;
  /** Start renaming in place. */
  onRename: () => void;
  /** Ask to delete. */
  onDelete: () => void;
  /** New file inside this folder (folders only). */
  onNewFile: () => void;
};

/**
 * The "…" menu of a tree row. Clicks inside never reach the row (which would
 * open or toggle it), and closing the menu doesn't pull focus back to its
 * button, which would end a rename that just started. Keyboard users have the
 * same actions as hotkeys on the tree (F2, Delete), so the button is skipped
 * by Tab.
 */
export function RowMenu({ node, onRename, onDelete, onNewFile }: RowMenuProps) {
  return (
    <div className="ml-auto flex" onClick={(e) => e.stopPropagation()}>
      <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <Button
            variant="ghost"
            size="icon-xs"
            tabIndex={-1}
            aria-label={`Actions for ${node.name}`}
            className="opacity-0 group-hover:opacity-100 focus-visible:opacity-100 data-[state=open]:opacity-100"
          >
            <MoreHorizontal />
          </Button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="start" onCloseAutoFocus={(e) => e.preventDefault()}>
          {node.folder ? (
            <DropdownMenuItem onSelect={onNewFile}>
              <FilePlus />
              New file here
            </DropdownMenuItem>
          ) : null}
          <DropdownMenuItem onSelect={onRename}>
            <Pencil />
            Rename
          </DropdownMenuItem>
          <DropdownMenuSeparator />
          <DropdownMenuItem variant="destructive" onSelect={onDelete}>
            <Trash2 />
            Delete
          </DropdownMenuItem>
        </DropdownMenuContent>
      </DropdownMenu>
    </div>
  );
}
