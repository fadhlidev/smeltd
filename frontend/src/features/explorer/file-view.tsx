"use client";

import { useQuery } from "@tanstack/react-query";

import { Skeleton } from "@/components/ui/skeleton";
import { errorMessage } from "@/lib/smeltd/http";

import { fileQuery } from "./api";

/**
 * The text of the file `path`, read-only. Editing comes with the canvas and
 * YAML editor; until then this shows what is on disk.
 */
export function FileView({ path }: { path: string }) {
  const { data, error, isPending } = useQuery(fileQuery(path));
  if (isPending) {
    return (
      <div role="status" aria-label={`Loading ${path}`} className="flex flex-col gap-2 p-4">
        <Skeleton className="h-4 w-2/3" />
        <Skeleton className="h-4 w-1/2" />
      </div>
    );
  }
  if (error) {
    return (
      <p role="alert" className="p-4 text-sm text-destructive">
        {errorMessage(error)}
      </p>
    );
  }
  if (!data.content) return <p className="p-4 text-sm text-muted-foreground">This file is empty.</p>;
  return (
    <pre aria-label={`Content of ${path}`} className="p-4 font-mono text-sm whitespace-pre">
      {data.content}
    </pre>
  );
}
