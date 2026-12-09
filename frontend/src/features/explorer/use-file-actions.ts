"use client";

import { useMutation, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";

import { errorMessage } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { createFile, deletePath, movePath } from "./api";
import { useTabsStore } from "./tabs-store";

/** A rename or move request. */
export type MoveRequest = { from: string; to: string };

/** A delete request: the path and whether it is a folder. */
export type DeleteRequest = { path: string; folder: boolean };

/** A file creation request: project-relative `path` and optional initial `content`. */
export type CreateRequest = string | { path: string; content?: string };

/**
 * The explorer's changes to the project: create, move and delete. Each
 * refreshes the file list when done, keeps the open tabs in step, and reports
 * a failure (e.g. the name is taken) as a toast with the server's message.
 */
export function useFileActions() {
  const client = useQueryClient();
  const tabs = useTabsStore();
  /** Refetches the tree and any open file after a change. */
  const onSettled = () => client.invalidateQueries({ queryKey: smeltdKeys.files() });
  /** Shows why a change failed. */
  const onError = (err: unknown) => {
    toast.error(errorMessage(err));
  };

  const create = useMutation({
    mutationFn: (req: CreateRequest) => (typeof req === "string" ? createFile(req) : createFile(req.path, req.content ?? "")),
    onSuccess: (_, req) => tabs.open(typeof req === "string" ? req : req.path),
    onError,
    onSettled,
  });
  const move = useMutation({
    mutationFn: ({ from, to }: MoveRequest) => movePath(from, to),
    onSuccess: (_, { from, to }) => tabs.moved(from, to),
    onError,
    onSettled,
  });
  const remove = useMutation({
    mutationFn: ({ path, folder }: DeleteRequest) => deletePath(path, folder),
    onSuccess: (_, { path }) => tabs.removed(path),
    onError,
    onSettled,
  });
  return { create, move, remove };
}
