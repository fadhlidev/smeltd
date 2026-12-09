import { queryOptions } from "@tanstack/react-query";

import type { Answer } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";

/** Environment detail returned by `GET /api/v1/environments/{name}`. */
export type EnvironmentDetail = Answer<"/environments/{name}", "get">;

/** Project metadata returned by `GET /api/v1/project`. */
export type ProjectInfo = Answer<"/project", "get">;

/** Query keys for settings resources. */
export const settingsKeys = {
  secrets: ["smeltd", "secrets"] as const,
  environments: ["smeltd", "environments"] as const,
  project: ["smeltd", "project"] as const,
};

/** Lists stored secret names (`GET /api/v1/secrets`). */
export const secretsQuery = queryOptions({
  queryKey: settingsKeys.secrets,
  queryFn: async ({ signal }) => (await http.get<Answer<"/secrets", "get">>("/secrets", { signal })).data.secrets,
});

/** Stores or updates a secret value (`PUT /api/v1/secrets/{name}`). */
export async function saveSecret(name: string, value: string): Promise<void> {
  await http.put(`/secrets/${encodeURIComponent(name)}`, { value });
}

/** Removes a stored secret (`DELETE /api/v1/secrets/{name}`). */
export async function deleteSecret(name: string): Promise<void> {
  await http.delete(`/secrets/${encodeURIComponent(name)}`);
}

/** Lists project environments (`GET /api/v1/environments`). */
export const environmentsQuery = queryOptions({
  queryKey: settingsKeys.environments,
  queryFn: async ({ signal }) => (await http.get<Answer<"/environments", "get">>("/environments", { signal })).data.environments,
});

/** Reads one environment's variables and ETag (`GET /api/v1/environments/{name}`). */
export async function fetchEnvironment(name: string): Promise<EnvironmentDetail> {
  return (await http.get<EnvironmentDetail>(`/environments/${encodeURIComponent(name)}`)).data;
}

/** Saves (creates or updates) an environment (`PUT /api/v1/environments/{name}`). */
export async function saveEnvironment(name: string, vars: Record<string, string>, etag?: string): Promise<void> {
  const headers: Record<string, string> = {};
  if (etag) headers["If-Match"] = etag;
  else headers["If-None-Match"] = "*";
  await http.put(`/environments/${encodeURIComponent(name)}`, { vars }, { headers });
}

/** Deletes an environment (`DELETE /api/v1/environments/{name}`). */
export async function deleteEnvironment(name: string, etag: string): Promise<void> {
  await http.delete(`/environments/${encodeURIComponent(name)}`, { headers: { "If-Match": etag } });
}

/** Reads active project metadata (`GET /api/v1/project`). */
export const projectQuery = queryOptions({
  queryKey: settingsKeys.project,
  queryFn: async ({ signal }) => (await http.get<ProjectInfo>("/project", { signal })).data,
});
