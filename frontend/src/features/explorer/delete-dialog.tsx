"use client";

import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";

import type { TreeNode } from "./tree";

/** The entry to delete and the answers. */
export type DeleteDialogProps = {
  /** The file or folder to delete, or `null` while closed. */
  node: TreeNode | null;
  /** Keep it. */
  onCancel: () => void;
  /** Delete it. */
  onConfirm: (node: TreeNode) => void;
};

/**
 * Confirms a delete, saying what goes: a folder takes everything inside. Every
 * deleted file keeps its revisions, so the text says it can be restored.
 */
export function DeleteDialog({ node, onCancel, onConfirm }: DeleteDialogProps) {
  return (
    <AlertDialog open={node !== null} onOpenChange={(open) => !open && onCancel()}>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>Delete {node?.name}?</AlertDialogTitle>
          <AlertDialogDescription>
            {node?.folder
              ? "The folder and every file in it are deleted. Each file can be restored from its history."
              : "The file can be restored from its history."}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>Cancel</AlertDialogCancel>
          <AlertDialogAction variant="destructive" onClick={() => node && onConfirm(node)}>
            Delete
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
