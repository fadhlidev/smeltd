"use client";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Copy, KeyRound, Monitor, Moon, Pencil, Plus, SlidersHorizontal, Sun, Trash2 } from "lucide-react";
import { useTheme } from "next-themes";
import { type FormEvent, useState } from "react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Can } from "@/features/auth";
import { PageHeader } from "@/features/shell";
import { errorMessage } from "@/lib/smeltd/http";

import {
  deleteEnvironment,
  deleteSecret,
  environmentsQuery,
  fetchEnvironment,
  projectQuery,
  saveEnvironment,
  saveSecret,
  secretsQuery,
  settingsKeys,
} from "./api";

/**
 * Studio and engine settings (`/settings`): encrypted secrets, project
 * environments, active project info, and theme appearance.
 */
export function SettingsPage() {
  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
      <PageHeader title="Settings" />
      <div className="min-h-0 flex-1 overflow-y-auto p-6">
        <Tabs defaultValue="secrets" className="mx-auto flex max-w-4xl flex-col gap-4">
          <TabsList className="self-start">
            <TabsTrigger value="secrets">Secrets</TabsTrigger>
            <TabsTrigger value="environments">Environments</TabsTrigger>
            <TabsTrigger value="general">General</TabsTrigger>
          </TabsList>

          <TabsContent value="secrets">
            <SecretsSection />
          </TabsContent>

          <TabsContent value="environments">
            <EnvironmentsSection />
          </TabsContent>

          <TabsContent value="general">
            <GeneralSection />
          </TabsContent>
        </Tabs>
      </div>
    </div>
  );
}

/** Encrypted secret store management (`GET/PUT/DELETE /api/v1/secrets`). */
function SecretsSection() {
  const client = useQueryClient();
  const { data, error, isPending } = useQuery(secretsQuery);
  const [open, setOpen] = useState(false);
  const [name, setName] = useState("");
  const [value, setValue] = useState("");

  const save = useMutation({
    mutationFn: () => saveSecret(name.trim(), value),
    onSuccess: () => {
      toast.success(`Saved secret "${name.trim()}".`);
      setOpen(false);
      setName("");
      setValue("");
      void client.invalidateQueries({ queryKey: settingsKeys.secrets });
    },
    onError: (err) => toast.error(errorMessage(err)),
  });

  const remove = useMutation({
    mutationFn: deleteSecret,
    onSuccess: (_, secretName) => {
      toast.success(`Deleted secret "${secretName}".`);
      void client.invalidateQueries({ queryKey: settingsKeys.secrets });
    },
    onError: (err) => toast.error(errorMessage(err)),
  });

  /** Copies the `${secret:NAME}` placeholder to the clipboard. */
  const copyRef = (secretName: string) => {
    const ref = `\${secret:${secretName}}`;
    void navigator.clipboard?.writeText(ref);
    toast.success(`Copied ${ref}`);
  };

  /** Submits the add/update secret form. */
  const onSubmit = (e: FormEvent) => {
    e.preventDefault();
    if (!name.trim() || !value) {
      toast.error("Name and value are required.");
      return;
    }
    save.mutate();
  };

  return (
    <section className="rounded-lg border bg-card p-6 text-card-foreground shadow-xs">
      <div className="mb-4 flex flex-row items-center justify-between gap-2">
        <div>
          <h2 className="text-base font-semibold">Secrets</h2>
          <p className="text-sm text-muted-foreground">Encrypted values referenced in YAML as ${"{secret:NAME}"}.</p>
        </div>
        <Can need="admin">
          <Button size="sm" onClick={() => setOpen(true)}>
            <Plus /> Add secret
          </Button>
        </Can>
      </div>
      <div>
        {isPending ? (
          <Skeleton className="h-12 w-full" />
        ) : error ? (
          <p role="alert" className="text-sm text-destructive">
            {errorMessage(error)}
          </p>
        ) : !data || data.length === 0 ? (
          <Empty className="py-8">
            <EmptyHeader>
              <EmptyMedia variant="icon">
                <KeyRound />
              </EmptyMedia>
              <EmptyTitle>No secrets yet</EmptyTitle>
              <EmptyDescription>Store database passwords and API tokens safely outside YAML files.</EmptyDescription>
            </EmptyHeader>
            <Can need="admin">
              <Button size="sm" onClick={() => setOpen(true)}>
                <Plus /> Add secret
              </Button>
            </Can>
          </Empty>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Reference</TableHead>
                <TableHead className="text-right">Actions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {data.map((secretName) => (
                <TableRow key={secretName}>
                  <TableCell className="font-medium">{secretName}</TableCell>
                  <TableCell>
                    <Badge variant="secondary" className="font-mono text-xs">{`\${secret:${secretName}}`}</Badge>
                  </TableCell>
                  <TableCell className="text-right">
                    <div className="inline-flex items-center gap-1">
                      <Button variant="ghost" size="icon-sm" aria-label={`Copy ${secretName}`} onClick={() => copyRef(secretName)}>
                        <Copy className="size-3.5" />
                      </Button>
                      <Can need="admin">
                        <Button
                          variant="ghost"
                          size="icon-sm"
                          aria-label={`Delete ${secretName}`}
                          disabled={remove.isPending}
                          onClick={() => remove.mutate(secretName)}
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

      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Add secret</DialogTitle>
            <DialogDescription>Values are encrypted on the server and never sent back to the browser.</DialogDescription>
          </DialogHeader>
          <form onSubmit={onSubmit} className="flex flex-col gap-3">
            <label className="flex flex-col gap-1 text-xs font-medium">
              Secret name
              <Input value={name} onChange={(e) => setName(e.target.value)} placeholder="PG_PASS" required />
            </label>
            <label className="flex flex-col gap-1 text-xs font-medium">
              Secret value
              <Input type="password" value={value} onChange={(e) => setValue(e.target.value)} placeholder="••••••••" required />
            </label>
            <DialogFooter>
              <Button type="submit" disabled={save.isPending}>
                {save.isPending ? "Saving…" : "Save"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </section>
  );
}

/** One editable environment variable row. */
type VarRow = { key: string; value: string };

/** Project environment management (`GET/PUT/DELETE /api/v1/environments`). */
function EnvironmentsSection() {
  const client = useQueryClient();
  const { data, error, isPending } = useQuery(environmentsQuery);
  const [editing, setEditing] = useState<{ mode: "create" } | { mode: "edit"; name: string; etag: string; rows: VarRow[] } | null>(null);

  const remove = useMutation({
    mutationFn: async (envName: string) => {
      const detail = await fetchEnvironment(envName);
      await deleteEnvironment(envName, detail.etag);
    },
    onSuccess: (_, envName) => {
      toast.success(`Deleted environment "${envName}".`);
      void client.invalidateQueries({ queryKey: settingsKeys.environments });
    },
    onError: (err) => toast.error(errorMessage(err)),
  });

  /** Opens an existing environment for editing. */
  const openEdit = async (envName: string) => {
    try {
      const detail = await fetchEnvironment(envName);
      const vars = (detail.vars ?? {}) as Record<string, unknown>;
      const rows = Object.entries(vars).map(([key, value]) => ({ key, value: value == null ? "" : String(value) }));
      setEditing({ mode: "edit", name: envName, etag: detail.etag, rows: rows.length > 0 ? rows : [{ key: "", value: "" }] });
    } catch (err) {
      toast.error(errorMessage(err));
    }
  };

  return (
    <section className="rounded-lg border bg-card p-6 text-card-foreground shadow-xs">
      <div className="mb-4 flex flex-row items-center justify-between gap-2">
        <div>
          <h2 className="text-base font-semibold">Environments</h2>
          <p className="text-sm text-muted-foreground">Named variable sets (`dev`, `prod`) loaded with `--env` or in Run controls.</p>
        </div>
        <Can need="editor">
          <Button size="sm" onClick={() => setEditing({ mode: "create" })}>
            <Plus /> New environment
          </Button>
        </Can>
      </div>
      <div>
        {isPending ? (
          <Skeleton className="h-12 w-full" />
        ) : error ? (
          <p role="alert" className="text-sm text-destructive">
            {errorMessage(error)}
          </p>
        ) : !data || data.length === 0 ? (
          <Empty className="py-8">
            <EmptyHeader>
              <EmptyMedia variant="icon">
                <SlidersHorizontal />
              </EmptyMedia>
              <EmptyTitle>No environments yet</EmptyTitle>
              <EmptyDescription>Define per-environment variables like `dev` and `prod`.</EmptyDescription>
            </EmptyHeader>
            <Can need="editor">
              <Button size="sm" onClick={() => setEditing({ mode: "create" })}>
                <Plus /> New environment
              </Button>
            </Can>
          </Empty>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>File</TableHead>
                <TableHead className="text-right">Actions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {data.map((envName) => (
                <TableRow key={envName}>
                  <TableCell className="font-medium">{envName}</TableCell>
                  <TableCell className="font-mono text-xs text-muted-foreground">env/{envName}.yaml</TableCell>
                  <TableCell className="text-right">
                    <div className="inline-flex items-center gap-1">
                      <Can need="editor">
                        <Button variant="ghost" size="icon-sm" aria-label={`Edit ${envName}`} onClick={() => void openEdit(envName)}>
                          <Pencil className="size-3.5" />
                        </Button>
                        <Button
                          variant="ghost"
                          size="icon-sm"
                          aria-label={`Delete ${envName}`}
                          disabled={remove.isPending}
                          onClick={() => remove.mutate(envName)}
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

      {editing ? (
        <EnvironmentDialog
          state={editing}
          onClose={() => setEditing(null)}
          onSaved={() => {
            setEditing(null);
            void client.invalidateQueries({ queryKey: settingsKeys.environments });
          }}
        />
      ) : null}
    </section>
  );
}

/** Dialog to create or edit an environment's key-value variables. */
function EnvironmentDialog({
  state,
  onClose,
  onSaved,
}: {
  state: { mode: "create" } | { mode: "edit"; name: string; etag: string; rows: VarRow[] };
  onClose: () => void;
  onSaved: () => void;
}) {
  const isEdit = state.mode === "edit";
  const [name, setName] = useState(isEdit ? state.name : "");
  const [rows, setRows] = useState<VarRow[]>(() => (isEdit ? state.rows : [{ key: "DATA_DIR", value: "./data" }]));
  const [saving, setSaving] = useState(false);

  /** Updates key or value on variable row `idx`. */
  const updateRow = (idx: number, field: "key" | "value", val: string) => {
    setRows((prev) => prev.map((r, i) => (i === idx ? { ...r, [field]: val } : r)));
  };

  /** Saves the environment file via `PUT /api/v1/environments/{name}`. */
  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const clean = name.trim();
    if (!clean) {
      toast.error("Environment name is required.");
      return;
    }
    const vars: Record<string, string> = {};
    for (const r of rows) {
      if (r.key.trim()) vars[r.key.trim()] = r.value;
    }
    setSaving(true);
    try {
      await saveEnvironment(clean, vars, isEdit ? state.etag : undefined);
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
          <DialogTitle>{isEdit ? `Edit ${state.name}` : "New environment"}</DialogTitle>
          <DialogDescription>Flat key-value variables saved to `env/&lt;name&gt;.yaml`.</DialogDescription>
        </DialogHeader>
        <form onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
          <label className="flex flex-col gap-1 text-xs font-medium">
            Name
            <Input value={name} disabled={isEdit} placeholder="dev" onChange={(e) => setName(e.target.value)} required />
          </label>
          <div className="flex max-h-60 flex-col gap-2 overflow-y-auto pr-1">
            {rows.map((row, idx) => (
              <div key={idx} className="flex items-center gap-2">
                <Input
                  aria-label={`Variable key ${idx + 1}`}
                  placeholder="KEY"
                  value={row.key}
                  onChange={(e) => updateRow(idx, "key", e.target.value)}
                  className="w-2/5 font-mono text-xs"
                />
                <Input
                  aria-label={`Variable value ${idx + 1}`}
                  placeholder="value"
                  value={row.value}
                  onChange={(e) => updateRow(idx, "value", e.target.value)}
                  className="flex-1 font-mono text-xs"
                />
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-sm"
                  aria-label={`Remove variable ${idx + 1}`}
                  onClick={() => setRows((prev) => prev.filter((_, i) => i !== idx))}
                >
                  <Trash2 className="size-3.5" />
                </Button>
              </div>
            ))}
          </div>
          <Button type="button" variant="outline" size="sm" className="self-start" onClick={() => setRows((prev) => [...prev, { key: "", value: "" }])}>
            <Plus className="size-3.5" /> Add variable
          </Button>
          <DialogFooter>
            <Button type="submit" disabled={saving}>
              {saving ? "Saving…" : "Save"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

/** Appearance theme switcher and active project metadata. */
function GeneralSection() {
  const { theme, setTheme } = useTheme();
  const { data: project } = useQuery(projectQuery);

  return (
    <div className="flex flex-col gap-4">
      <section className="rounded-lg border bg-card p-6 text-card-foreground shadow-xs">
        <div className="mb-4">
          <h2 className="text-base font-semibold">Appearance</h2>
          <p className="text-sm text-muted-foreground">Choose how Smeltd Studio looks on this device.</p>
        </div>
        <div className="flex flex-wrap gap-2">
          <Button variant={theme === "light" ? "default" : "outline"} size="sm" onClick={() => setTheme("light")}>
            <Sun className="size-3.5" /> Light
          </Button>
          <Button variant={theme === "dark" ? "default" : "outline"} size="sm" onClick={() => setTheme("dark")}>
            <Moon className="size-3.5" /> Dark
          </Button>
          <Button variant={theme === "system" ? "default" : "outline"} size="sm" onClick={() => setTheme("system")}>
            <Monitor className="size-3.5" /> System
          </Button>
        </div>
      </section>

      <section className="rounded-lg border bg-card p-6 text-card-foreground shadow-xs">
        <div className="mb-4">
          <h2 className="text-base font-semibold">Project</h2>
          <p className="text-sm text-muted-foreground">Active project directory served by the engine.</p>
        </div>
        <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-2 text-sm">
          <dt className="text-muted-foreground">Name</dt>
          <dd className="font-medium">{project?.name ?? "—"}</dd>
          <dt className="text-muted-foreground">Directory</dt>
          <dd className="font-mono text-xs">{project?.dir ?? "—"}</dd>
        </dl>
      </section>
    </div>
  );
}
