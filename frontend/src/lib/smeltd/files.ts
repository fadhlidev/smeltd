/**
 * Reading and saving one project file through `/files/{path}`. Shared by the
 * explorer (which shows files) and the canvas (which edits definitions).
 * Saves are conditional on the ETag the text was read with, so a change
 * made elsewhere in between is never overwritten silently.
 */
import { queryOptions } from "@tanstack/react-query";

import type { Answer } from "./api";
import { http } from "./http";
import { smeltdKeys } from "./query-keys";

/** A file's text and the ETag it was read with. */
export type FileContent = { content: string; etag: string | null };

/** What a save answers: the path, its new ETag and size. */
export type WrittenFile = Answer<"/files/{path}", "put">;

/** URL of `path` under `/files`, each part encoded but the slashes kept. */
export function filesUrl(path: string): string {
  return `/files/${path.split("/").map(encodeURIComponent).join("/")}`;
}

/** Query for the raw text of `path` (`GET /files/{path}`), kept as text even when it looks like JSON. */
export function fileQuery(path: string) {
  return queryOptions({
    queryKey: smeltdKeys.file(path),
    queryFn: async ({ signal }): Promise<FileContent> => {
      const res = await http.get<string>(filesUrl(path), { signal, responseType: "text" });
      const etag: unknown = res.headers.etag;
      return { content: res.data, etag: typeof etag === "string" ? etag : null };
    },
  });
}

/**
 * Saves `content` to the existing file `path` if it still has ETag `etag`
 * (`If-Match`); otherwise the server answers 412 and nothing is written.
 * Without a known ETag the save is unconditional (`*`), still update-only.
 */
export async function saveFile(path: string, content: string, etag: string | null): Promise<WrittenFile> {
  const res = await http.put<WrittenFile>(filesUrl(path), content, {
    headers: { "Content-Type": "application/octet-stream", "If-Match": etag ?? "*" },
  });
  return res.data;
}
