"use client";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { CheckCircle2, Pencil, Play, Plug, Plus, Trash2, XCircle } from "lucide-react";
import { type FormEvent, useState } from "react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Can } from "@/features/auth";
import { PageHeader } from "@/features/shell";
import { errorMessage } from "@/lib/smeltd/http";

import {
  connectionKeys,
  connectionsQuery,
  type ConnectionSummary,
  deleteConnection,
  fetchConnection,
  saveConnection,
  testConnection,
} from "./api";

/** Preset field templates for common connection types so users never start from a blank form. */
const CONNECTION_PRESETS: Record<string, Record<string, string>> = {
  postgres: { host: "localhost", port: "5432", database: "app", username: "postgres", password: "${secret:PG_PASS}" },
  mysql: { host: "localhost", port: "3306", database: "app", username: "root", password: "${secret:MYSQL_PASS}" },
  mariadb: { host: "localhost", port: "3306", database: "app", username: "root", password: "${secret:MARIADB_PASS}" },
  sqlite: { path: "data/local.db" },
  sqlserver: { host: "localhost", port: "1433", database: "master", username: "sa", password: "${secret:MSSQL_PASS}" },
  clickhouse: { url: "http://localhost:8123", database: "default", username: "default", password: "${secret:CH_PASS}" },
  snowflake: { account: "org-acct", warehouse: "COMPUTE_WH", database: "ANALYTICS", username: "etl", password: "${secret:SF_PASS}" },
  bigquery: { project: "my-gcp-project", dataset: "analytics", credentials: "${secret:GCP_SA_JSON}" },
  s3: { bucket: "my-bucket", region: "us-east-1", access_key: "${secret:AWS_KEY}", secret_key: "${secret:AWS_SECRET}" },
  gcs: { bucket: "my-bucket", credentials: "${secret:GCP_SA_JSON}" },
  azure_blob: { account: "myaccount", container: "data", sas_token: "${secret:AZURE_SAS}" },
  sftp: { host: "sftp.example.com", port: "22", username: "etl", password: "${secret:SFTP_PASS}" },
  ftp: { host: "ftp.example.com", port: "21", username: "etl", password: "${secret:FTP_PASS}" },
  http: { base_url: "https://api.example.com", token: "${secret:API_TOKEN}" },
};

/** One editable key-value row inside the connection form. */
type KvRow = { key: string; value: string };

/** State of the create/edit dialog. */
type DialogState = { mode: "create" } | { mode: "edit"; name: string; etag: string; type: string; rows: KvRow[] };

/** Converts a connection's `keys` map into editable key-value rows (excluding `type`). */
function toRows(keys: Record<string, unknown>): KvRow[] {
  return Object.entries(keys)
    .filter(([k]) => k !== "type")
    .map(([key, value]) => ({ key, value: value === null || value === undefined ? "" : String(value) }));
}

/** Converts `type` and key-value `rows` into the backend `keys` payload. */
function buildKeys(type: string, rows: KvRow[]): Record<string, unknown> {
  const out: Record<string, unknown> = { type };
  for (const row of rows) {
    const k = row.key.trim();
    if (!k) continue;
    const v = row.value.trim();
    if (k === "port" && /^\d+$/.test(v)) out[k] = Number(v);
    else out[k] = v;
  }
  return out;
}

/**
 * Shared project connections (`/connections`): list, create, edit, test, and
 * delete `connections/<name>.yaml` entries with preset templates.
 */
export function ConnectionsPage() {
  const client = useQueryClient();
  const { data, error, isPending } = useQuery(connectionsQuery);
  const [dialog, setDialog] = useState<DialogState | null>(null);
  const [testing, setTesting] = useState<string | null>(null);

  const remove = useMutation({
    mutationFn: async (name: string) => {
      const detail = await fetchConnection(name);
      await deleteConnection(name, detail.etag);
    },
    onSuccess: (_, name) => {
      toast.success(`Deleted connection "${name}".`);
      void client.invalidateQueries({ queryKey: connectionKeys.all });
    },
    onError: (err) => toast.error(errorMessage(err)),
  });

  /** Opens the edit dialog preloaded with the connection's saved keys and ETag. */
  const openEdit = async (summary: ConnectionSummary) => {
    try {
      const detail = await fetchConnection(summary.name);
      const keys = (detail.keys ?? {}) as Record<string, unknown>;
      const fallbackType = typeof summary.type === "string" ? summary.type : "postgres";
      const type = typeof keys.type === "string" ? keys.type : fallbackType;
      setDialog({ mode: "edit", name: summary.name, etag: detail.etag, type, rows: toRows(keys) });
    } catch (err) {
      toast.error(errorMessage(err));
    }
  };

  /** Runs a live connectivity check on saved connection `name`. */
  const runTest = async (name: string) => {
    setTesting(name);
    try {
      const res = await testConnection({ name });
      if (res.ok) toast.success(`"${name}" connected${res.version ? ` (${res.version})` : ""}.`);
      else toast.error(res.error?.summary ?? `Connection "${name}" failed.`);
    } catch (err) {
      toast.error(errorMessage(err));
    } finally {
      setTesting(null);
    }
  };

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
      <PageHeader
        title="Connections"
        action={
          <Can need="editor">
            <Button size="sm" onClick={() => setDialog({ mode: "create" })}>
              <Plus /> New connection
            </Button>
          </Can>
        }
      />
      <div className="min-h-0 flex-1 overflow-y-auto p-6">
        {isPending ? (
          <div className="flex flex-col gap-2">
            <Skeleton className="h-10 w-full" />
            <Skeleton className="h-10 w-full" />
          </div>
        ) : error ? (
          <p role="alert" className="text-sm text-destructive">
            {errorMessage(error)}
          </p>
        ) : !data || data.length === 0 ? (
          <Empty className="my-12">
            <EmptyHeader>
              <EmptyMedia variant="icon">
                <Plug />
              </EmptyMedia>
              <EmptyTitle>No connections yet</EmptyTitle>
              <EmptyDescription>Add a database, warehouse, or storage connection to reuse across pipelines.</EmptyDescription>
            </EmptyHeader>
            <Can need="editor">
              <Button onClick={() => setDialog({ mode: "create" })}>
                <Plus /> New connection
              </Button>
            </Can>
          </Empty>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Type</TableHead>
                <TableHead>Status</TableHead>
                <TableHead className="text-right">Actions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {data.map((conn) => (
                <TableRow key={conn.name}>
                  <TableCell className="font-medium">{conn.name}</TableCell>
                  <TableCell>
                    <Badge variant="secondary">{typeof conn.type === "string" ? conn.type : "unknown"}</Badge>
                  </TableCell>
                  <TableCell>
                    {conn.ok ? (
                      <span className="inline-flex items-center gap-1 text-xs text-emerald-600 dark:text-emerald-400">
                        <CheckCircle2 className="size-3.5" /> Valid
                      </span>
                    ) : (
                      <span className="inline-flex items-center gap-1 text-xs text-destructive">
                        <XCircle className="size-3.5" /> Invalid
                      </span>
                    )}
                  </TableCell>
                  <TableCell className="text-right">
                    <div className="inline-flex items-center gap-1">
                      <Button variant="ghost" size="sm" disabled={testing === conn.name} onClick={() => void runTest(conn.name)}>
                        <Play className="size-3.5" /> {testing === conn.name ? "Testing…" : "Test"}
                      </Button>
                      <Can need="editor">
                        <Button variant="ghost" size="icon-sm" aria-label={`Edit ${conn.name}`} onClick={() => void openEdit(conn)}>
                          <Pencil className="size-3.5" />
                        </Button>
                        <Button
                          variant="ghost"
                          size="icon-sm"
                          aria-label={`Delete ${conn.name}`}
                          disabled={remove.isPending}
                          onClick={() => remove.mutate(conn.name)}
                        >
                          <Trash2 className="size-3.5" />
                        </Button>
                      </Can>
                    </div>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
      </div>
      {dialog ? (
        <ConnectionDialog
          state={dialog}
          onClose={() => setDialog(null)}
          onSaved={() => {
            setDialog(null);
            void client.invalidateQueries({ queryKey: connectionKeys.all });
          }}
        />
      ) : null}
    </div>
  );
}

/** Create or edit dialog for a single connection definition. */
function ConnectionDialog({ state, onClose, onSaved }: { state: DialogState; onClose: () => void; onSaved: () => void }) {
  const isEdit = state.mode === "edit";
  const [name, setName] = useState(isEdit ? state.name : "");
  const [type, setType] = useState(isEdit ? state.type : "postgres");
  const [rows, setRows] = useState<KvRow[]>(() => (isEdit ? state.rows : toRows(CONNECTION_PRESETS.postgres)));
  const [saving, setSaving] = useState(false);
  const [testing, setTesting] = useState(false);

  /** Switches connection type and loads its preset fields when creating a new connection. */
  const changeType = (next: string) => {
    setType(next);
    if (!isEdit && CONNECTION_PRESETS[next]) {
      setRows(toRows(CONNECTION_PRESETS[next]));
    }
  };

  /** Updates key or value on row `idx`. */
  const updateRow = (idx: number, field: "key" | "value", val: string) => {
    setRows((prev) => prev.map((r, i) => (i === idx ? { ...r, [field]: val } : r)));
  };

  /** Tests the unsaved keys in the dialog. */
  const handleTest = async () => {
    setTesting(true);
    try {
      const res = await testConnection({ keys: buildKeys(type, rows) });
      if (res.ok) toast.success(`Connection OK${res.version ? ` (${res.version})` : ""}.`);
      else toast.error(res.error?.summary ?? "Connection test failed.");
    } catch (err) {
      toast.error(errorMessage(err));
    } finally {
      setTesting(false);
    }
  };

  /** Saves the connection YAML via `PUT /api/v1/connections/{name}`. */
  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const clean = name.trim();
    if (!clean) {
      toast.error("Connection name is required.");
      return;
    }
    setSaving(true);
    try {
      await saveConnection(clean, buildKeys(type, rows), isEdit ? state.etag : undefined);
      toast.success(isEdit ? `Updated "${clean}".` : `Created "${clean}".`);
      onSaved();
    } catch (err) {
      toast.error(errorMessage(err));
    } finally {
      setSaving(false);
    }
  };

  return (
    <Dialog open onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="max-w-lg">
        <DialogHeader>
          <DialogTitle>{isEdit ? `Edit ${state.name}` : "New connection"}</DialogTitle>
          <DialogDescription>Reference passwords as ${"{secret:NAME}"} — plain-text passwords are never saved.</DialogDescription>
        </DialogHeader>
        <form onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
          <div className="grid grid-cols-2 gap-3">
            <label className="flex flex-col gap-1 text-xs font-medium">
              Name
              <Input
                value={name}
                disabled={isEdit}
                placeholder="prod_postgres"
                onChange={(e) => setName(e.target.value)}
                required
              />
            </label>
            <label className="flex flex-col gap-1 text-xs font-medium">
              Type
              <select
                aria-label="Connection type"
                value={type}
                onChange={(e) => changeType(e.target.value)}
                className="h-9 rounded-md border bg-background px-2 text-sm"
              >
                {Object.keys(CONNECTION_PRESETS).map((k) => (
                  <option key={k} value={k}>
                    {k}
                  </option>
                ))}
              </select>
            </label>
          </div>

          <div className="flex max-h-60 flex-col gap-2 overflow-y-auto pr-1">
            {rows.map((row, idx) => (
              <div key={idx} className="flex items-center gap-2">
                <Input
                  aria-label={`Field key ${idx + 1}`}
                  placeholder="key"
                  value={row.key}
                  onChange={(e) => updateRow(idx, "key", e.target.value)}
                  className="w-1/3 font-mono text-xs"
                />
                <Input
                  aria-label={`Field value ${idx + 1}`}
                  placeholder="value"
                  value={row.value}
                  onChange={(e) => updateRow(idx, "value", e.target.value)}
                  className="flex-1 font-mono text-xs"
                />
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-sm"
                  aria-label={`Remove field ${idx + 1}`}
                  onClick={() => setRows((prev) => prev.filter((_, i) => i !== idx))}
                >
                  <Trash2 className="size-3.5" />
                </Button>
              </div>
            ))}
          </div>

          <Button type="button" variant="outline" size="sm" className="self-start" onClick={() => setRows((prev) => [...prev, { key: "", value: "" }])}>
            <Plus className="size-3.5" /> Add field
          </Button>

          <DialogFooter className="gap-2">
            <Button type="button" variant="outline" disabled={testing} onClick={() => void handleTest()}>
              <Play className="size-3.5" /> {testing ? "Testing…" : "Test"}
            </Button>
            <Button type="submit" disabled={saving}>
              {saving ? "Saving…" : "Save"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
