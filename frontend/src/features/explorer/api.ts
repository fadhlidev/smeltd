import { queryOptions } from "@tanstack/react-query";

import type { Answer, Body } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { filesUrl } from "./paths";

/** A file's text and the ETag it was read with. */
export type FileContent = { content: string; etag: string | null };

/** Every file and folder of the project (`GET /files`), sorted by path. */
export const fileTreeQuery = queryOptions({
  queryKey: smeltdKeys.fileTree(),
  queryFn: async ({ signal }) => (await http.get<Answer<"/files", "get">>("/files", { signal })).data.files,
});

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

/** Creates an empty file at `path` (missing folders too); fails with 412 if it exists. */
export async function createFile(path: string): Promise<Answer<"/files/{path}", "put">> {
  const res = await http.put<Answer<"/files/{path}", "put">>(filesUrl(path), "", {
    headers: { "Content-Type": "application/octet-stream", "If-None-Match": "*" },
  });
  return res.data;
}

/** Renames or moves the file or folder `from` to `to`; never overwrites. */
export async function movePath(from: string, to: string): Promise<Answer<"/files/{path}", "patch">> {
  const body: Body<"/files/{path}", "patch"> = { to };
  return (await http.patch<Answer<"/files/{path}", "patch">>(filesUrl(from), body)).data;
}

/**
 * Deletes `path`. The user just confirmed it, so a file goes whatever its
 * current content (`If-Match: *`); its revisions stay restorable. A folder
 * goes with everything inside.
 */
export async function deletePath(path: string, folder: boolean): Promise<void> {
  await http.delete(filesUrl(path), folder ? { params: { recursive: true } } : { headers: { "If-Match": "*" } });
}
