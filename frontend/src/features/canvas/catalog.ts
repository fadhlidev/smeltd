/**
 * The node and task catalog (`GET /nodes`, `GET /tasks`): what the palette
 * offers and what the canvas shows for each step type. It only changes with
 * the engine binary, so it is never refetched in a session.
 */
import { queryOptions } from "@tanstack/react-query";

import type { Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import type { GraphKind } from "./graph";

/** One step type as the catalog lists it. */
export type CatalogEntry = Schema<"CatalogEntry">;

/** One palette group: a category title and its types in catalog order. */
export type CatalogGroup = { label: string; entries: CatalogEntry[] };

/** Acronyms and product names preserved with exact casing in human-readable step labels. */
const SPECIAL_WORDS: Record<string, string> = {
  ai: "AI",
  amqp: "AMQP",
  api: "API",
  arff: "ARFF",
  avro: "Avro",
  aws: "AWS",
  bigquery: "BigQuery",
  cdc: "CDC",
  clickhouse: "ClickHouse",
  couchdb: "CouchDB",
  csv: "CSV",
  db: "DB",
  dtd: "DTD",
  elasticsearch: "Elasticsearch",
  ftp: "FTP",
  ftps: "FTPS",
  ga4: "GA4",
  gcs: "GCS",
  gzip: "GZIP",
  hl7: "HL7",
  http: "HTTP",
  id: "ID",
  imap: "IMAP",
  ipc: "IPC",
  javascript: "JavaScript",
  js: "JS",
  json: "JSON",
  kafka: "Kafka",
  ldap: "LDAP",
  ldif: "LDIF",
  mongodb: "MongoDB",
  mqtt: "MQTT",
  msgbox: "Message Box",
  mssql: "MSSQL",
  mysql: "MySQL",
  nagios: "Nagios",
  orc: "ORC",
  pgp: "PGP",
  pop3: "POP3",
  postgres: "PostgreSQL",
  postgresql: "PostgreSQL",
  redshift: "Redshift",
  rest: "REST",
  rss: "RSS",
  s3: "S3",
  salesforce: "Salesforce",
  sftp: "SFTP",
  snmp: "SNMP",
  snowflake: "Snowflake",
  splunk: "Splunk",
  sql: "SQL",
  ssh: "SSH",
  stax: "StAX",
  syslog: "Syslog",
  unix: "Unix",
  url: "URL",
  uuid: "UUID",
  v4: "v4",
  wasm: "WASM",
  webservice: "Web Service",
  xml: "XML",
  xsd: "XSD",
  xsl: "XSL",
  yaml: "YAML",
};

/** Small connector words kept lowercase when not the first word. */
const MINOR_WORDS = new Set(["a", "an", "and", "as", "at", "by", "for", "from", "in", "into", "of", "on", "or", "to", "with"]);

/**
 * Turns a snake_case step type id (e.g. `bulk_load_into_mysql`) into a clean,
 * human-readable title (e.g. `Bulk Load into MySQL`).
 */
export function stepDisplayName(type: string): string {
  return type
    .split("_")
    .filter(Boolean)
    .map((raw, idx) => {
      const lower = raw.toLowerCase();
      if (SPECIAL_WORDS[lower]) return SPECIAL_WORDS[lower];
      if (idx > 0 && MINOR_WORDS.has(lower)) return lower;
      return lower.charAt(0).toUpperCase() + lower.slice(1);
    })
    .join(" ");
}

/** Catalog path for the steps of `kind`: nodes for pipelines, tasks for workflows. */
function catalogPath(kind: GraphKind): "/nodes" | "/tasks" {
  return kind === "Pipeline" ? "/nodes" : "/tasks";
}

/** Query for the step types a `kind` definition can use. */
export function catalogQuery(kind: GraphKind) {
  const path = catalogPath(kind);
  return queryOptions({
    queryKey: smeltdKeys.catalog(path),
    queryFn: async ({ signal }) => (await http.get<CatalogEntry[]>(path, { signal })).data,
    staleTime: Infinity,
  });
}

/**
 * The entries whose display name, type, category, or summary contains `search`
 * (any case), grouped by category in first-seen order. A blank search keeps them all.
 */
export function groupCatalog(entries: readonly CatalogEntry[], search: string): CatalogGroup[] {
  const needle = search.trim().toLowerCase();
  const groups = new Map<string, CatalogEntry[]>();
  for (const e of entries) {
    const label = stepDisplayName(e.type);
    const hay = `${label} ${e.type} ${e.category_label} ${e.summary}`.toLowerCase();
    if (needle && !hay.includes(needle)) continue;
    groups.set(e.category_label, [...(groups.get(e.category_label) ?? []), e]);
  }
  return [...groups].map(([label, list]) => ({ label, entries: list }));
}
