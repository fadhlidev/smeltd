"use client";

/**
 * The run history as a table, newest first: status, what ran, how it was
 * started, when and how long. A row opens the run; "Load more" reads the
 * next page.
 */
import { useInfiniteQuery } from "@tanstack/react-query";
import { History } from "lucide-react";
import Link from "next/link";

import { Button } from "@/components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { duration, RunStatus } from "@/features/runs";
import { SectionEmpty } from "@/features/shell";
import { errorMessage } from "@/lib/smeltd/http";

import { localTime, type RunFilter, type RunSummary, runsQuery } from "./history";
import { runHref } from "./route";

/** How a run was started: by its schedule, or by hand. */
export function startedBy(run: RunSummary): string {
  return run.schedule ? `Schedule ${run.schedule}` : "By hand";
}

/** Props of {@link RunList}. */
export type RunListProps = { filter: RunFilter };

/** The runs `filter` keeps, a page at a time; says so when there are none. */
export function RunList({ filter }: RunListProps) {
  const list = useInfiniteQuery(runsQuery(filter));
  const rows = list.data?.pages.flat() ?? [];

  if (list.isError)
    return (
      <p role="alert" className="p-4 text-sm text-destructive">
        {errorMessage(list.error)}
      </p>
    );
  if (list.isSuccess && rows.length === 0) return <SectionEmpty icon={History} title="No runs" />;
  return (
    <div className="min-h-0 flex-1 overflow-auto p-4">
      <Table aria-label="Runs">
        <TableHeader>
          <TableRow>
            <TableHead>Status</TableHead>
            <TableHead>Definition</TableHead>
            <TableHead>Started by</TableHead>
            <TableHead>Started</TableHead>
            <TableHead className="text-right">Took</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {rows.map((run) => (
            <TableRow key={run.run_id}>
              <TableCell>
                <RunStatus status={run.status} />
              </TableCell>
              <TableCell>
                <Link href={runHref(run.run_id, filter)} className="font-medium hover:underline">
                  {run.name}
                </Link>
                <div className="text-xs text-muted-foreground">{run.path ?? "Unsaved definition"}</div>
              </TableCell>
              <TableCell className="text-muted-foreground">{startedBy(run)}</TableCell>
              <TableCell className="text-muted-foreground">{localTime(run.started_at)}</TableCell>
              <TableCell className="text-right tabular-nums">
                {typeof run.duration_ms === "number" ? duration(run.duration_ms) : "…"}
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
      {list.hasNextPage && (
        <div className="flex justify-center pt-3">
          <Button variant="outline" size="sm" disabled={list.isFetchingNextPage} onClick={() => void list.fetchNextPage()}>
            Load more
          </Button>
        </div>
      )}
    </div>
  );
}
