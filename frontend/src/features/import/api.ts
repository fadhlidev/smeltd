/**
 * Calls of the import endpoints: `POST /import/preview` converts an upload
 * and writes nothing, `POST /import/apply` converts it again and writes the
 * files. Both take the upload as a multipart form.
 */
import type { Answer, Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";

/** What a preview answers: the files the import would write and its report. */
export type ImportPreview = Answer<"/import/preview", "post">;

/** What applying answers: the files written and the report. */
export type ImportApplied = Answer<"/import/apply", "post">;

/** One file the import produces. */
export type ImportedFile = Schema<"ImportedFile">;

/** One line of the import report. */
export type ImportEntry = Schema<"ImportEntry">;

/**
 * Converting a big upload takes longer than an ordinary request; the server
 * bounds the work itself (file count and bytes).
 */
export const IMPORT_TIMEOUT_MS = 120_000;

/** What to send: the uploaded files and the project folder the definitions go to. */
export type ImportRequest = {
  /** Files picked or dropped; their names (with folders when known) are the source paths. */
  files: readonly File[];
  /** Project folder for the definitions, `""` for the project root. */
  folder: string;
};

/** The path a picked file is sent under: its folder-relative path when the browser knows it, else its name. */
export function sourceName(file: File): string {
  return file.webkitRelativePath || file.name;
}

/** The multipart form for `req`, with `overwrite` when given. */
export function importForm(req: ImportRequest, overwrite?: boolean): FormData {
  const form = new FormData();
  for (const file of req.files) form.append("file", file, sourceName(file));
  const folder = req.folder.trim();
  if (folder) form.append("folder", folder);
  if (overwrite !== undefined) form.append("overwrite", String(overwrite));
  return form;
}

/** Converts `req` and answers what the import would write; nothing is written. */
export async function previewImport(req: ImportRequest): Promise<ImportPreview> {
  return (await http.post<ImportPreview>("/import/preview", importForm(req), { timeout: IMPORT_TIMEOUT_MS })).data;
}

/**
 * Converts `req` and writes every file, all or nothing: an existing file
 * fails the whole import with 409 unless `overwrite`.
 */
export async function applyImport(req: ImportRequest, overwrite: boolean): Promise<ImportApplied> {
  return (await http.post<ImportApplied>("/import/apply", importForm(req, overwrite), { timeout: IMPORT_TIMEOUT_MS })).data;
}
