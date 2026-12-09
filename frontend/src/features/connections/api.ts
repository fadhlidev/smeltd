import { queryOptions } from "@tanstack/react-query";

import type { Answer } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";

/** Summary row returned by `GET /api/v1/connections`. */
export type ConnectionSummary = Answer<"/connections", "get">["connections"][number];

/** Full connection detail returned by `GET /api/v1/connections/{name}`. */
export type ConnectionDetail = Answer<"/connections/{name}", "get">;

/** Result of `POST /api/v1/connections/test`. */
export type ConnectionTestResult = Answer<"/connections/test", "post">;

/** Query key factory for connections. */
export const connectionKeys = {
  all: ["smeltd", "connections"] as const,
  detail: (name: string) => ["smeltd", "connections", name] as const,
};

/** Lists all project connections (`GET /api/v1/connections`). */
export const connectionsQuery = queryOptions({
  queryKey: connectionKeys.all,
  queryFn: async ({ signal }) => (await http.get<Answer<"/connections", "get">>("/connections", { signal })).data.connections,
});

/** Reads a single connection's keys and ETag (`GET /api/v1/connections/{name}`). */
export async function fetchConnection(name: string): Promise<ConnectionDetail> {
  return (await http.get<ConnectionDetail>(`/connections/${encodeURIComponent(name)}`)).data;
}

/** Saves (creates or updates) connection `name` (`PUT /api/v1/connections/{name}`). */
export async function saveConnection(name: string, keys: Record<string, unknown>, etag?: string): Promise<void> {
  const headers: Record<string, string> = {};
  if (etag) headers["If-Match"] = etag;
  else headers["If-None-Match"] = "*";
  await http.put(`/connections/${encodeURIComponent(name)}`, { keys }, { headers });
}

/** Deletes connection `name` (`DELETE /api/v1/connections/{name}`). */
export async function deleteConnection(name: string, etag: string): Promise<void> {
  await http.delete(`/connections/${encodeURIComponent(name)}`, { headers: { "If-Match": etag } });
}

/** Tests a saved connection by `name` or unsaved `keys` (`POST /api/v1/connections/test`). */
export async function testConnection(payload: { name?: string; keys?: Record<string, unknown> }): Promise<ConnectionTestResult> {
  return (await http.post<ConnectionTestResult>("/connections/test", payload)).data;
}
