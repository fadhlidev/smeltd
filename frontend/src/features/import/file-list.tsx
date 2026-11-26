"use client";

import { ClipboardList, FileCog, Network, Workflow } from "lucide-react";
import type { ReactNode } from "react";

import { Badge } from "@/components/ui/badge";

import type { ImportedFile, ImportEntry } from "./api";
import { countLevels, entriesFor, KIND_LABEL } from "./report";

/** What the list can show: one produced file (by path), or the whole report. */
export type Selection = { file: string } | "report";

/** Icon per produced file kind. */
const KIND_ICON = { pipeline: Network, workflow: Workflow, connection: FileCog } as const;

/**
 * The files the import would write, and the whole report above them. Each
 * file shows its kind, whether it replaces an existing file, and how many
 * report lines and problems it has.
 */
export function FileList({
  files,
  report,
  selected,
  onSelect,
}: {
  files: readonly ImportedFile[];
  report: readonly ImportEntry[];
  selected: Selection;
  onSelect: (s: Selection) => void;
}) {
  const all = countLevels(report);
  return (
    <ul aria-label="Files to import" className="flex flex-col gap-0.5 text-sm">
      <Row active={selected === "report"} onClick={() => onSelect("report")} label="Report">
        <ClipboardList className="size-4 flex-none" aria-hidden />
        <span className="flex-1 truncate">Report</span>
        <Counts errors={all.error} warnings={all.warning} />
      </Row>
      {files.map((f) => {
        const Icon = KIND_ICON[f.kind];
        const lv = countLevels(entriesFor(f, report));
        const errors = lv.error + f.issues.filter((d) => d.severity === "error").length;
        const warnings = lv.warning + f.issues.filter((d) => d.severity === "warning").length;
        return (
          <Row
            key={f.path}
            active={typeof selected === "object" && selected.file === f.path}
            onClick={() => onSelect({ file: f.path })}
            label={f.path}
          >
            <Icon className="size-4 flex-none" aria-label={KIND_LABEL[f.kind]} />
            <span className="flex-1 truncate font-mono text-xs" title={`${f.path} ← ${f.source}`}>
              {f.path}
            </span>
            {f.exists && <Badge variant="outline">Exists</Badge>}
            <Counts errors={errors} warnings={warnings} />
          </Row>
        );
      })}
    </ul>
  );
}

/** One selectable row of the list. */
function Row({ active, onClick, label, children }: { active: boolean; onClick: () => void; label: string; children: ReactNode }) {
  return (
    <li>
      <button
        type="button"
        aria-label={label}
        aria-current={active ? "true" : undefined}
        onClick={onClick}
        className={`flex w-full items-center gap-2 rounded-md px-2 py-1.5 text-left hover:bg-muted ${active ? "bg-muted font-medium" : ""}`}
      >
        {children}
      </button>
    </li>
  );
}

/** Error and warning counts as small badges; nothing when both are zero. */
function Counts({ errors, warnings }: { errors: number; warnings: number }) {
  return (
    <>
      {errors > 0 && (
        <Badge variant="destructive" aria-label={`${errors} errors`}>
          {errors}
        </Badge>
      )}
      {warnings > 0 && (
        <Badge variant="secondary" aria-label={`${warnings} warnings`}>
          {warnings}
        </Badge>
      )}
    </>
  );
}
