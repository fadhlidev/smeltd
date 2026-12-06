/**
 * Plugin Registry and Manager API helpers using TanStack Query and axios.
 */
import { queryOptions } from "@tanstack/react-query";

import type { Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

/** One installed WASM plugin returned by `GET /plugins`. */
export type InstalledPlugin = Schema<"InstalledPlugin">;

/** One registry catalog plugin returned by `GET /plugins/catalog`. */
export type CatalogPlugin = Schema<"CatalogPlugin">;

/** Request body for `POST /plugins/install`. */
export type InstallPluginRequest = Schema<"InstallPluginRequest">;

/** Query options for `GET /plugins`. */
export function pluginsQuery() {
  return queryOptions({
    queryKey: smeltdKeys.plugins(),
    queryFn: async ({ signal }) => (await http.get<InstalledPlugin[]>("/plugins", { signal })).data,
  });
}

/** Query options for `GET /plugins/catalog`. */
export function pluginCatalogQuery() {
  return queryOptions({
    queryKey: smeltdKeys.pluginCatalog(),
    queryFn: async ({ signal }) =>
      (await http.get<CatalogPlugin[]>("/plugins/catalog", { signal })).data,
  });
}

/** Installs or upgrades a WASM plugin via `POST /plugins/install`. */
export async function installPlugin(req: InstallPluginRequest): Promise<InstalledPlugin> {
  return (await http.post<InstalledPlugin>("/plugins/install", req)).data;
}

/** Toggles a plugin's enabled state via `PATCH /plugins/{id}`. */
export async function togglePlugin(id: string, enabled: boolean): Promise<InstalledPlugin> {
  return (await http.patch<InstalledPlugin>(`/plugins/${encodeURIComponent(id)}`, { enabled }))
    .data;
}

/** Uninstalls a plugin via `DELETE /plugins/{id}`. */
export async function uninstallPlugin(id: string): Promise<void> {
  await http.delete(`/plugins/${encodeURIComponent(id)}`);
}
