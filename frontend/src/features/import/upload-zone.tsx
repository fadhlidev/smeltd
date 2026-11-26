"use client";

import { FileUp } from "lucide-react";
import { type DragEvent, useRef, useState } from "react";

import { Button } from "@/components/ui/button";

import { ACCEPTED } from "./report";

/**
 * Where an upload starts: drop files on it, or pick them. Hands every
 * file over at once; `busy` dims it while a preview runs.
 */
export function UploadZone({ busy, onFiles }: { busy: boolean; onFiles: (files: File[]) => void }) {
  const input = useRef<HTMLInputElement | null>(null);
  const [over, setOver] = useState(false);

  /** Takes the dropped files, if any. */
  const drop = (e: DragEvent) => {
    e.preventDefault();
    setOver(false);
    const files = [...e.dataTransfer.files];
    if (files.length > 0) onFiles(files);
  };

  return (
    <div
      role="group"
      aria-label="Drop files to import"
      aria-busy={busy}
      onDragOver={(e) => {
        e.preventDefault();
        setOver(true);
      }}
      onDragLeave={() => setOver(false)}
      onDrop={drop}
      className={`flex flex-col items-center gap-3 rounded-lg border-2 border-dashed p-8 text-sm text-muted-foreground ${
        over ? "border-primary bg-muted" : "border-border"
      } ${busy ? "opacity-60" : ""}`}
    >
      <FileUp className="size-8" aria-hidden />
      <span>.ktr · .kjb · .xml · .zip</span>
      <Button type="button" disabled={busy} onClick={() => input.current?.click()}>
        {busy ? "Reading…" : "Choose files"}
      </Button>
      <input
        ref={input}
        type="file"
        multiple
        accept={ACCEPTED}
        aria-label="Files to import"
        className="hidden"
        onChange={(e) => {
          const files = [...(e.target.files ?? [])];
          e.target.value = "";
          if (files.length > 0) onFiles(files);
        }}
      />
    </div>
  );
}
