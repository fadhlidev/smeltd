/**
 * Data Profiling, Reusable Data Quality Rules, and AI Assist API client helpers.
 */
import { queryOptions } from "@tanstack/react-query";

import type { Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

/** Column profile report returned by `POST /quality/profile`. */
export type ProfileReport = Schema<"ProfileReport">;

/** Reusable data quality rule returned by `GET /quality/rules`. */
export type QualityRule = Schema<"QualityRule">;

/** Data quality evaluation report returned by `POST /quality/evaluate` and `GET /quality/reports`. */
export type QualityReport = Schema<"QualityReport">;

/** Generated pipeline YAML response from `POST /ai/generate-pipeline`. */
export type GeneratePipelineResponse = Schema<"GeneratePipelineResponse">;

/** Error explanation response from `POST /ai/explain-error`. */
export type ExplainErrorResponse = Schema<"ExplainErrorResponse">;

/** Column mapping suggestions response from `POST /ai/suggest-mapping`. */
export type SuggestMappingResponse = Schema<"SuggestMappingResponse">;

/** Query options for `GET /quality/rules`. */
export function qualityRulesQuery() {
  return queryOptions({
    queryKey: smeltdKeys.qualityRules(),
    queryFn: async ({ signal }) =>
      (await http.get<QualityRule[]>("/quality/rules", { signal })).data,
  });
}

/** Query options for `GET /quality/reports`. */
export function qualityReportsQuery() {
  return queryOptions({
    queryKey: smeltdKeys.qualityReports(),
    queryFn: async ({ signal }) =>
      (await http.get<QualityReport[]>("/quality/reports", { signal })).data,
  });
}

/** Runs column profiling on a pipeline node via `POST /quality/profile`. */
export async function runProfile(req: Schema<"ProfileRequest">): Promise<ProfileReport> {
  return (await http.post<ProfileReport>("/quality/profile", req)).data;
}

/** Creates or updates a reusable quality rule via `POST /quality/rules`. */
export async function saveQualityRule(rule: QualityRule): Promise<QualityRule> {
  return (await http.post<QualityRule>("/quality/rules", rule)).data;
}

/** Deletes a reusable quality rule via `DELETE /quality/rules/{id}`. */
export async function deleteQualityRule(id: string): Promise<void> {
  await http.delete(`/quality/rules/${encodeURIComponent(id)}`);
}

/** Evaluates quality rules against a pipeline via `POST /quality/evaluate`. */
export async function evaluateQuality(
  req: Schema<"EvaluateQualityRequest">,
): Promise<QualityReport> {
  return (await http.post<QualityReport>("/quality/evaluate", req)).data;
}

/** Generates a Smeltd pipeline YAML from a natural-language prompt. */
export async function aiGeneratePipeline(description: string): Promise<GeneratePipelineResponse> {
  return (await http.post<GeneratePipelineResponse>("/ai/generate-pipeline", { description })).data;
}

/** Explains a run or validation error and proposes fixes. */
export async function aiExplainError(error: string): Promise<ExplainErrorResponse> {
  return (await http.post<ExplainErrorResponse>("/ai/explain-error", { error })).data;
}

/** Suggests source-to-target column mappings. */
export async function aiSuggestMapping(
  source_columns: string[],
  target_columns: string[],
): Promise<SuggestMappingResponse> {
  return (
    await http.post<SuggestMappingResponse>("/ai/suggest-mapping", {
      source_columns,
      target_columns,
    })
  ).data;
}
