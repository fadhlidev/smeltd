/**
 * Previews: the first records a node sends (or rejects), by running the
 * part of the pipeline that feeds it (`POST /preview`) on the text on
 * screen with the file's run settings.
 */
import { queryOptions } from "@tanstack/react-query";

import type { Body, Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { declaredParams, missingParams, paramValues } from "./params";
import type { RunSettings } from "./run-store";

/** Records a preview asks for unless told otherwise. */
export const PREVIEW_LIMIT = 100;

/**
 * What a preview runs, frozen when asked (later edits don't rerun it).
 * `params` is typed as values by name (the API document has a bare object).
 */
export type PreviewRequest = Omit<Body<"/preview", "post">, "params"> & { params?: Record<string, unknown> };

/** The answer of a preview. */
export type PreviewAnswer = Schema<"PreviewAnswer">;

/**
 * The request previewing `node` of `path` (text `definition`) with the
 * file's run `settings`; `errors` shows what the node rejects. Throws
 * when a required parameter has no value: the engine would refuse it.
 */
export function previewRequest(
  path: string,
  definition: string,
  settings: RunSettings,
  node: string,
  errors = false,
): PreviewRequest {
  const params = declaredParams(definition);
  const missing = missingParams(params, settings.params);
  if (missing.length > 0) throw new Error(`Set ${missing.join(", ")} in the run settings first.`);
  return { path, definition, env: settings.env, params: paramValues(params, settings.params), node, errors, limit: PREVIEW_LIMIT };
}

/** Query for `request`'s preview; the same request is never run twice. */
export function previewQuery(request: PreviewRequest) {
  return queryOptions({
    queryKey: smeltdKeys.preview(request),
    queryFn: async ({ signal }) => (await http.post<PreviewAnswer>("/preview", request, { signal })).data,
    staleTime: Infinity,
    retry: false,
  });
}
