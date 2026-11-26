"use client";

import { useMutation, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";

import { errorMessage } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { applyImport, type ImportApplied, type ImportRequest, previewImport } from "./api";

/** The preview of an upload; nothing is written. A failure shows next to the upload, not as a toast. */
export function usePreviewImport() {
  return useMutation({ mutationFn: (req: ImportRequest) => previewImport(req) });
}

/**
 * Writes an upload's files. On success the project tree reloads and
 * `onDone` gets what was written; on failure a toast says why (a 409 names
 * the file already there).
 */
export function useApplyImport(onDone: (applied: ImportApplied) => void) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: ({ req, overwrite }: { req: ImportRequest; overwrite: boolean }) => applyImport(req, overwrite),
    onSuccess: async (applied) => {
      await client.invalidateQueries({ queryKey: smeltdKeys.files() });
      const n = applied.files.length;
      toast.success(`Imported ${n} ${n === 1 ? "file" : "files"}`);
      onDone(applied);
    },
    onError: (err) => toast.error(`Couldn't import: ${errorMessage(err)}`),
  });
}
