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
  connections: () => [...smeltdKeys.all, "connections"] as const,
  tables: (connection: string) => [...smeltdKeys.connections(), "tables", connection] as const,
  /** Fields a node sends, sampled from a definition text (the text is part of the key: another text, another sample). */
  fields: (definition: string, node: string, port: string | null, errors: boolean) =>
    [...smeltdKeys.all, "fields", definition, node, port, errors] as const,
  /** Engine check of a definition text (a pure function of the text). */
  validation: (definition: string) => [...smeltdKeys.all, "validation", definition] as const,
  environments: () => [...smeltdKeys.all, "environments"] as const,
  storages: () => [...smeltdKeys.all, "storages"] as const,
  schedules: () => [...smeltdKeys.all, "schedules"] as const,
  /** One schedule as `GET /schedules/{name}` answers it. */
  schedule: (name: string) => [...smeltdKeys.schedules(), "detail", name] as const,
  /** When a pattern fires, by everything the preview asked. */
  schedulePreview: (request: object) => [...smeltdKeys.schedules(), "preview", request] as const,
  notifications: () => [...smeltdKeys.all, "notifications"] as const,
  /** One notification as `GET /notifications/{name}` answers it. */
  notification: (name: string) => [...smeltdKeys.notifications(), "detail", name] as const,
  runs: () => [...smeltdKeys.all, "runs"] as const,
  /** One run as `GET /runs/{id}` answers it. */
  run: (id: string) => [...smeltdKeys.runs(), "detail", id] as const,
  /** Every page of the run history, whatever the filter. */
  runLists: () => [...smeltdKeys.runs(), "list"] as const,
  /** The run history under one filter (pages of `GET /runs`). */
  runList: (filter: object) => [...smeltdKeys.runLists(), filter] as const,
  /** The definition text a run ran (`GET /runs/{id}/definition`). */
  runDefinition: (id: string) => [...smeltdKeys.runs(), "definition", id] as const,
  /** A node preview, by everything it ran (another text or setting, another preview). */
  preview: (request: object) => [...smeltdKeys.all, "preview", request] as const,
  /** Stored log lines of a run. */
  runLogs: (id: string) => [...smeltdKeys.runs(), "logs", id] as const,
  /** What a run's live events told so far (written by the events socket, never fetched). */
  runLive: (id: string) => [...smeltdKeys.runs(), "live", id] as const,
  /** Who Studio is signed in as (`GET /auth/me`). */
  me: () => [...smeltdKeys.all, "me"] as const,
  /** Studio's runtime settings (`/api/config`). */
  config: () => [...smeltdKeys.all, "config"] as const,
  /** Operations dashboard summary (`GET /ops/summary?days=N`). */
  opsSummary: (days: number) => [...smeltdKeys.all, "ops", "summary", days] as const,
  /** Installed WASM plugins (`GET /plugins`). */
  plugins: () => [...smeltdKeys.all, "plugins"] as const,
  /** Registry catalog of available plugins (`GET /plugins/catalog`). */
  pluginCatalog: () => [...smeltdKeys.all, "plugins", "catalog"] as const,
  /** Reusable data quality rules (`GET /quality/rules`). */
  qualityRules: () => [...smeltdKeys.all, "quality", "rules"] as const,
  /** Recent data quality evaluation reports (`GET /quality/reports`). */
  qualityReports: () => [...smeltdKeys.all, "quality", "reports"] as const,
};
