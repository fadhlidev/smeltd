import { HttpResponse, http } from "msw";

import { API, server } from "@/test/msw";

import type { FileEntry } from "./tree";

export { renderWithQuery, testClient } from "@/test/query";

/** A sample project tree as `GET /files` lists it. */
export const PROJECT: FileEntry[] = [
  { path: "pipelines", kind: "folder" },
  { path: "pipelines/daily.pipeline.yaml", kind: "file", size: 12 },
  { path: "smeltd.yaml", kind: "file", size: 20 },
];

/** Answers `GET /files` with `entries`. */
export function serveTree(entries: FileEntry[] = PROJECT) {
  server.use(http.get(`${API}/files`, () => HttpResponse.json({ files: entries })));
}

/** An error answer in the backend's envelope. */
export function apiError(status: number, message: string) {
  return HttpResponse.json({ error: { code: "x", message } }, { status });
}
