"use client";

/**
 * Table of top failing definitions for the operations dashboard.
 */
import Link from "next/link";

import { CheckCircle2 } from "lucide-react";

import { Badge } from "@/components/ui/badge";
import { Empty, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

import { formatAlertTime, formatPercent, type TopFailure } from "./api";

/** Props for {@link TopFailuresTable}. */
export interface TopFailuresTableProps {
  /** Failing definitions sorted by failure count descending. */
  items: readonly TopFailure[];
}

/** Shows definitions with the most failures and links each row to its latest failed run. */
export function TopFailuresTable({ items }: TopFailuresTableProps) {
  return (
    <section aria-label="Top failures" className="rounded-lg border bg-card p-4 text-card-foreground">
      <h2 className="mb-3 text-sm font-medium">Top failures</h2>

      {items.length === 0 ? (
        <Empty className="py-6">
          <EmptyHeader>
            <EmptyMedia variant="icon">
              <CheckCircle2 />
            </EmptyMedia>
            <EmptyTitle>No failures</EmptyTitle>
          </EmptyHeader>
        </Empty>
      ) : (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Definition</TableHead>
              <TableHead>Failed</TableHead>
              <TableHead>Error rate</TableHead>
              <TableHead>Last failure</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {items.map((item) => (
              <TableRow key={`${item.kind}:${item.name}`}>
                <TableCell>
                  <div className="flex flex-col gap-0.5">
                    <Link
                      href={`/runs?run=${encodeURIComponent(item.last_run_id)}`}
                      className="font-medium hover:underline"
                    >
                      {item.name}
                    </Link>
                    {item.last_error && (
                      <span className="line-clamp-1 text-xs text-muted-foreground">
                        {item.last_error}
                      </span>
                    )}
                  </div>
                </TableCell>
                <TableCell className="tabular-nums">
                  {item.failures} / {item.total}
                </TableCell>
                <TableCell>
                  <Badge variant="destructive" className="tabular-nums">
                    {formatPercent(item.error_rate)}
                  </Badge>
                </TableCell>
                <TableCell className="text-xs text-muted-foreground tabular-nums">
                  {formatAlertTime(item.last_failed_at)}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
    </section>
  );
}
