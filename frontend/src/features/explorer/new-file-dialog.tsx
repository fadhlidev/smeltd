"use client";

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

/** Where the new file goes and what to do with the chosen path. */
export type NewFileDialogProps = {
  /** Folder to start the path in, or `null` while the dialog is closed. */
  folder: string | null;
  /** Close without creating. */
  onClose: () => void;
  /** Create the file at the project-relative `path`. */
  onCreate: (path: string) => void;
};

/**
 * Asks for the path of a new file, prefilled with the folder it was asked
 * for. Missing folders in the path get created with it. Paths the server
 * would refuse are explained before anything is sent.
 */
export function NewFileDialog({ folder, onClose, onCreate }: NewFileDialogProps) {
  return (
    <Dialog open={folder !== null} onOpenChange={(open) => !open && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>New file</DialogTitle>
          <DialogDescription>Path inside the project. Missing folders are created too.</DialogDescription>
        </DialogHeader>
        {folder !== null ? <PathForm key={folder} folder={folder} onCreate={onCreate} /> : null}
      </DialogContent>
    </Dialog>
  );
}

/** The path field and its submit button; remounted per folder so it starts fresh. */
function PathForm({ folder, onCreate }: { folder: string; onCreate: (path: string) => void }) {
  const [path, setPath] = useState(folder === ROOT_ID ? "" : joinPath(folder, ""));
  const [error, setError] = useState<string | null>(null);

  /** Checks the path, then hands it over. */
  const submit = (e: FormEvent) => {
    e.preventDefault();
    const clean = path.trim();
    const problem = checkPath(clean);
    setError(problem);
    if (!problem) onCreate(clean);
  };

  return (
    <form onSubmit={submit} className="flex flex-col gap-4" noValidate>
      <div className="flex flex-col gap-1.5">
        <Input
          autoFocus
          aria-label="File path"
          aria-invalid={error !== null}
          aria-describedby={error ? "new-file-error" : undefined}
          placeholder="pipelines/daily.pipeline.yaml"
          value={path}
          onChange={(e) => setPath(e.target.value)}
        />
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
