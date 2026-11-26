"use client";

import { useState } from "react";

import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { errorMessage } from "@/lib/smeltd/http";

import type { ImportPreview } from "./api";
import { FileList, type Selection } from "./file-list";
import { FilePreview } from "./file-preview";
import { ReportList } from "./report-list";
import { existing, firstToOpen } from "./report";
import { UploadZone } from "./upload-zone";
import { useApplyImport, usePreviewImport } from "./use-import";

/** Props of {@link ImportDialog}. */
export type ImportDialogProps = {
  open: boolean;
  onClose: () => void;
  /** Gets the file to show once the import is written (the first definition). */
  onImported: (path: string) => void;
};

/**
 * Imports definitions from other tools' files: drop or pick them, look at
 * what they become (graph, YAML, report), then write them. Nothing is
 * written before Import. Closing drops the upload.
 */
export function ImportDialog({ open, onClose, onImported }: ImportDialogProps) {
  return (
    <Dialog open={open} onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="flex h-[85vh] flex-col sm:max-w-5xl">
        <DialogHeader>
          <DialogTitle>Import</DialogTitle>
          <DialogDescription>Nothing is written until you import.</DialogDescription>
        </DialogHeader>
        {open && <ImportBody onImported={onImported} />}
      </DialogContent>
    </Dialog>
  );
}

/** The upload, its preview and the Import button; mounted fresh on every open. */
function ImportBody({ onImported }: { onImported: (path: string) => void }) {
  const [files, setFiles] = useState<File[]>([]);
  const [folder, setFolder] = useState("");
  const [asked, setAsked] = useState("");
  const [overwrite, setOverwrite] = useState(false);
  const [selected, setSelected] = useState<Selection>("report");
  const preview = usePreviewImport();
  // Kept across re-previews (another folder), so the view doesn't blank while one runs.
  const [shown, setShown] = useState<ImportPreview | null>(null);
  const apply = useApplyImport((applied) => {
    const first = shown ? firstToOpen(applied.files, shown.files) : (applied.files[0]?.path ?? null);
    if (first) onImported(first);
  });

  /** Previews `next` into `into`, showing the first file once it answers. */
  const run = (next: File[], into: string) => {
    preview.mutate(
      { files: next, folder: into },
      {
        onSuccess: (p) => {
          setShown(p);
          setAsked(into);
          setSelected(p.files[0] ? { file: p.files[0].path } : "report");
        },
      },
    );
  };

  /** Starts over with the files just picked or dropped. */
  const pick = (next: File[]) => {
    setFiles(next);
    run(next, folder);
  };

  const clash = shown ? existing(shown) : [];
  const blocked = !shown || shown.files.length === 0 || (clash.length > 0 && !overwrite) || preview.isPending;

  return (
    <div className="flex min-h-0 flex-1 flex-col gap-3">
      {shown ? (
        <Preview preview={shown} selected={selected} onSelect={setSelected} />
      ) : (
        <UploadZone busy={preview.isPending} onFiles={pick} />
      )}
      {preview.error && (
        <p role="alert" className="text-sm text-destructive">
          {errorMessage(preview.error)}
        </p>
      )}
      <DialogFooter className="items-center gap-3 sm:justify-between">
        <div className="flex flex-wrap items-center gap-3">
          <Label className="font-normal">
            Folder
            <Input
              aria-label="Folder"
              placeholder="project root"
              className="h-8 w-48"
              value={folder}
              onChange={(e) => setFolder(e.target.value)}
              onBlur={() => files.length > 0 && folder.trim() !== asked.trim() && run(files, folder)}
              onKeyDown={(e) => {
                if (e.key === "Enter" && files.length > 0) run(files, folder);
              }}
            />
          </Label>
          {clash.length > 0 && (
            <Label className="font-normal">
              <Checkbox aria-label="Replace existing files" checked={overwrite} onCheckedChange={(v) => setOverwrite(v === true)} />
              Replace {clash.length} existing
            </Label>
          )}
        </div>
        <div className="flex gap-2">
          {shown && (
            <Button
              variant="ghost"
              onClick={() => {
                preview.reset();
                setShown(null);
                setFiles([]);
                setOverwrite(false);
              }}
            >
              Start over
            </Button>
          )}
          <Button disabled={blocked || apply.isPending} onClick={() => apply.mutate({ req: { files, folder: asked }, overwrite })}>
            {apply.isPending ? "Importing…" : shown ? `Import ${shown.files.length}` : "Import"}
          </Button>
        </div>
      </DialogFooter>
    </div>
  );
}

/** The produced files on the left, the selected one (or the whole report) on the right. */
function Preview({ preview, selected, onSelect }: { preview: ImportPreview; selected: Selection; onSelect: (s: Selection) => void }) {
  const file = typeof selected === "object" ? preview.files.find((f) => f.path === selected.file) : undefined;
  return (
    <div className="flex min-h-0 flex-1 gap-3">
      <nav aria-label="Import result" className="w-64 flex-none overflow-auto border-r pr-2">
        <FileList files={preview.files} report={preview.report} selected={selected} onSelect={onSelect} />
      </nav>
      <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-auto">
        {file ? <FilePreview file={file} report={preview.report} /> : <ReportList entries={preview.report} />}
      </div>
    </div>
  );
}
