/**
 * Query key factory: every TanStack Query key in Studio comes from here, so
 * invalidation can target a whole area (`smeltdKeys.all`) or one entry.
 */
export const smeltdKeys = {
  all: ["smeltd"] as const,
  system: () => [...smeltdKeys.all, "system"] as const,
  version: () => [...smeltdKeys.system(), "version"] as const,
  files: () => [...smeltdKeys.all, "files"] as const,
  fileTree: () => [...smeltdKeys.files(), "tree"] as const,
  file: (path: string) => [...smeltdKeys.files(), "content", path] as const,
  catalog: (path: "/nodes" | "/tasks") => [...smeltdKeys.all, "catalog", path] as const,
};
