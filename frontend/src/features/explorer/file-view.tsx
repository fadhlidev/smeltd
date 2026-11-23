"use client";

import { useQuery } from "@tanstack/react-query";

import { Skeleton } from "@/components/ui/skeleton";
import { DefinitionEditor, isDefinitionPath } from "@/features/canvas";
import { fileQuery } from "@/lib/smeltd/files";
import { errorMessage } from "@/lib/smeltd/http";

/**
 * The file `path`: Pipeline and Workflow definitions open in the canvas
 * editor; any other file shows its text, read-only.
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
  if (isDefinitionPath(path)) return <DefinitionEditor path={path} file={data} />;
  if (!data.content) return <p className="p-4 text-sm text-muted-foreground">This file is empty.</p>;
  return (
    <pre aria-label={`Content of ${path}`} className="p-4 font-mono text-sm whitespace-pre">
      {data.content}
    </pre>
  );
}
