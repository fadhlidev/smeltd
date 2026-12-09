"use client";

import { FileCode2, GitBranch, Layers, SlidersHorizontal } from "lucide-react";
import { useState, type FormEvent } from "react";

import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";

import { ROOT_ID, checkPath, joinPath } from "./paths";

/** Template kind offered by {@link NewFileDialog}. */
export type NewFileKind = "pipeline" | "workflow" | "environment" | "custom";

/** Where the new file goes and what to do with the chosen path + starter content. */
export type NewFileDialogProps = {
  /** Folder to start the path in, or `null` while the dialog is closed. */
  folder: string | null;
  /** Optional initial template kind (defaults from `folder`). */
  initialKind?: NewFileKind;
  /** Close without creating. */
  onClose: () => void;
  /** Create the file at the project-relative `path` with optional starter `content`. */
  onCreate: (path: string, content?: string) => void;
};

/** Starter YAML content for guided file templates. */
export function starterContent(kind: NewFileKind, name: string): string {
  const cleanName = name.trim() || "untitled";
  switch (kind) {
    case "pipeline":
      return `apiVersion: smeltd/v1\nkind: Pipeline\nname: ${cleanName}\nnodes:\n  - id: generate\n    type: generate_records\n    limit: 5\n    fields:\n      - name: message\n        type: string\n        value: "hello from ${cleanName}"\n  - id: log\n    type: write_to_log\nlinks:\n  - from: generate\n    to: log\n`;
    case "workflow":
      return `apiVersion: smeltd/v1\nkind: Workflow\nname: ${cleanName}\ntasks:\n  - id: start\n    type: start\n  - id: done\n    type: success\nedges:\n  - from: start\n    to: done\n`;
    case "environment":
      return `# Environment variables for ${cleanName}\nENV_NAME: ${cleanName}\n`;
    case "custom":
      return "";
  }
}

/** Resolves the project-relative path for a guided `kind` and user-entered `raw`. */
export function resolveTemplatePath(kind: NewFileKind, folder: string, raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) return "";
  if (kind === "custom") return trimmed;
  if (trimmed.includes("/") || trimmed.endsWith(".yaml")) return trimmed;

  const baseDir =
    folder !== ROOT_ID
      ? folder
      : kind === "pipeline"
        ? "pipelines"
        : kind === "workflow"
          ? "workflows"
          : "env";
  const suffix =
    kind === "pipeline" ? ".pipeline.yaml" : kind === "workflow" ? ".workflow.yaml" : ".yaml";
  const filename = trimmed.endsWith(suffix) ? trimmed : `${trimmed}${suffix}`;
  return joinPath(baseDir, filename);
}

/** Picks a sensible default template kind based on the target folder. */
function defaultKindFor(folder: string, initial?: NewFileKind): NewFileKind {
  if (initial) return initial;
  if (folder === "workflows" || folder.startsWith("workflows/")) return "workflow";
  if (folder === "env" || folder.startsWith("env/")) return "environment";
  if (folder === ROOT_ID || folder === "pipelines" || folder.startsWith("pipelines/")) return "pipeline";
  return "custom";
}

/**
 * Guided creation dialog: lets users create a new Pipeline, Workflow,
 * Environment, or custom file with valid starter YAML instead of memorizing
 * file suffixes and boilerplate.
 */
export function NewFileDialog({ folder, initialKind, onClose, onCreate }: NewFileDialogProps) {
  return (
    <Dialog open={folder !== null} onOpenChange={(open) => !open && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>New file</DialogTitle>
          <DialogDescription>Choose a template or enter a custom path. Missing folders are created automatically.</DialogDescription>
        </DialogHeader>
        {folder !== null ? (
          <PathForm key={`${folder}:${initialKind ?? ""}`} folder={folder} initialKind={initialKind} onCreate={onCreate} />
        ) : null}
      </DialogContent>
    </Dialog>
  );
}

/** Template choices shown as selectable buttons. */
const KINDS: { id: NewFileKind; label: string; icon: typeof Layers; placeholder: string }[] = [
  { id: "pipeline", label: "Pipeline", icon: Layers, placeholder: "daily_orders" },
  { id: "workflow", label: "Workflow", icon: GitBranch, placeholder: "nightly_etl" },
  { id: "environment", label: "Environment", icon: SlidersHorizontal, placeholder: "dev" },
  { id: "custom", label: "Other file", icon: FileCode2, placeholder: "pipelines/daily.pipeline.yaml" },
];

/** The template picker, name/path input, and submit button; remounted per folder. */
function PathForm({
  folder,
  initialKind,
  onCreate,
}: {
  folder: string;
  initialKind?: NewFileKind;
  onCreate: (path: string, content?: string) => void;
}) {
  const [kind, setKind] = useState<NewFileKind>(() => defaultKindFor(folder, initialKind));
  const [raw, setRaw] = useState(kind === "custom" && folder !== ROOT_ID ? joinPath(folder, "") : "");
  const [error, setError] = useState<string | null>(null);

  const resolved = resolveTemplatePath(kind, folder, raw);
  const current = KINDS.find((k) => k.id === kind) ?? KINDS[0];

  /** Switches template kind and keeps custom folder prefix when switching to custom. */
  const pickKind = (next: NewFileKind) => {
    setKind(next);
    setError(null);
    if (next === "custom" && !raw.trim() && folder !== ROOT_ID) {
      setRaw(joinPath(folder, ""));
    }
  };

  /** Checks the resolved path, then creates the file with starter content. */
  const submit = (e: FormEvent) => {
    e.preventDefault();
    const target = resolveTemplatePath(kind, folder, raw);
    const problem = checkPath(target);
    setError(problem);
    if (!problem) {
      const content = starterContent(kind, raw.trim().replace(/\.pipeline\.yaml$|\.workflow\.yaml$|\.yaml$/, ""));
      onCreate(target, content);
    }
  };

  return (
    <form onSubmit={submit} className="flex flex-col gap-4" noValidate>
      <div role="radiogroup" aria-label="File type" className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        {KINDS.map((item) => {
          const Icon = item.icon;
          const active = kind === item.id;
          return (
            <Button
              key={item.id}
              type="button"
              variant={active ? "secondary" : "outline"}
              size="sm"
              aria-pressed={active}
              onClick={() => pickKind(item.id)}
              className="justify-start gap-1.5"
            >
              <Icon className="size-3.5 shrink-0" />
              {item.label}
            </Button>
          );
        })}
      </div>
      <div className="flex flex-col gap-1.5">
        <Input
          autoFocus
          aria-label="File path"
          aria-invalid={error !== null}
          aria-describedby={error ? "new-file-error" : undefined}
          placeholder={current.placeholder}
          value={raw}
          onChange={(e) => setRaw(e.target.value)}
        />
        {resolved && kind !== "custom" ? (
          <p className="font-mono text-xs text-muted-foreground">Creates: {resolved}</p>
        ) : null}
        {error ? (
          <p id="new-file-error" role="alert" className="text-sm text-destructive">
            {error}
          </p>
        ) : null}
      </div>
      <DialogFooter>
        <Button type="submit">Create</Button>
      </DialogFooter>
    </form>
  );
}
