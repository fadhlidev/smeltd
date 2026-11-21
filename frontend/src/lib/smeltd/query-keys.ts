/**
 * Query key factory: every TanStack Query key in Studio comes from here, so
 * invalidation can target a whole area (`smeltdKeys.all`) or one entry.
 */
export const smeltdKeys = {
  all: ["smeltd"] as const,
  system: () => [...smeltdKeys.all, "system"] as const,
  version: () => [...smeltdKeys.system(), "version"] as const,
};
