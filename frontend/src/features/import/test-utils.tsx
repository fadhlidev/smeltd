/**
 * Import test helpers: a sample preview, and msw answers for the import
 * endpoints that record what the form carried.
 */
import { HttpResponse, http } from "msw";

import { API, server } from "@/test/msw";

import type { ImportedFile, ImportEntry, ImportPreview } from "./api";

/** A converted pipeline with two steps; `b` is a placeholder. */
export const PIPELINE_FILE: ImportedFile = {
  path: "load.pipeline.yaml",
  kind: "pipeline",
  source: "load.ktr",
  content: `apiVersion: smeltd/v1
kind: Pipeline
name: load
nodes:
  - id: a
    type: generate_rows
  - id: b
    type: dummy
links:
  - { from: a, to: b }
`,
  exists: false,
  issues: [{ severity: "warning", summary: "Step a looks odd", location: { step: "a" } }],
};

/** A converted connection that is already in the project. */
export const CONNECTION_FILE: ImportedFile = {
  path: "connections/db.yaml",
  kind: "connection",
  source: "load.ktr",
  content: "db:\n  type: postgres\n  password: ${secret:DB_PASSWORD}\n",
  exists: true,
  issues: [],
};

/** The report of {@link PREVIEW}. */
export const REPORT: ImportEntry[] = [
  { level: "info", code: "converted", source: "load.ktr", step: "Gen", id: "a", message: "Converted Gen." },
  { level: "warning", code: "placeholder", source: "load.ktr", step: "Odd", id: "b", message: "Odd has no counterpart; replace it.", detail: "type OddStep" },
  {
    level: "warning",
    code: "secret_reference",
    source: "load.ktr",
    message: "The password of connection \"db\" was replaced by ${secret:DB_PASSWORD}. Store it with: smeltd secret set DB_PASSWORD",
  },
  { level: "error", code: "skipped", source: "broken.ktr", message: "broken.ktr could not be read." },
];

/** A preview with a pipeline, an existing connection, and a mixed report. */
export const PREVIEW: ImportPreview = { files: [PIPELINE_FILE, CONNECTION_FILE], report: REPORT };

/** What one import request carried: how many files (jsdom sends them all as `blob`), and the text fields. */
export type Sent = { files: number; folder: string | null; overwrite: string | null };

/**
 * Reads the multipart form of `request` from its raw text: under jsdom,
 * Node's own form parser trips over jsdom's `File`.
 */
async function sent(request: Request): Promise<Sent> {
  const body = await request.text();
  const files = [...body.matchAll(/name="file"; filename=/g)].length;
  /** The value of text field `name`, or `null` when absent. */
  const field = (name: string) => body.match(new RegExp(`name="${name}"\\r\\n\\r\\n([^\\r]*)`))?.[1] ?? null;
  return { files, folder: field("folder"), overwrite: field("overwrite") };
}

/** Answers `POST /import/preview` with `answer` (or `status` and an error), recording each request. */
export function servePreview(answer: ImportPreview = PREVIEW, status = 200) {
  const seen: Sent[] = [];
  server.use(
    http.post(`${API}/import/preview`, async ({ request }) => {
      seen.push(await sent(request));
      return status === 200 ? HttpResponse.json(answer) : HttpResponse.json({ error: { code: "x", message: "bad upload" } }, { status });
    }),
  );
  return seen;
}

/** Answers `POST /import/apply` with the files of {@link PREVIEW} written (or `status` and an error). */
export function serveApply(status = 201) {
  const seen: Sent[] = [];
  server.use(
    http.post(`${API}/import/apply`, async ({ request }) => {
      seen.push(await sent(request));
      return status === 201
        ? HttpResponse.json(
            { files: PREVIEW.files.map((f) => ({ path: f.path, etag: '"e"', size: 1 })), report: REPORT },
            { status: 201 },
          )
        : HttpResponse.json({ error: { code: "already_exists", message: "connections/db.yaml exists" } }, { status });
    }),
  );
  return seen;
}

/** A file named `name` holding a little XML. */
export function upload(name: string): File {
  return new File(["<transformation/>"], name, { type: "application/xml" });
}
