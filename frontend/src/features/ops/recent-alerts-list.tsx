"use client";

/**
 * Recent alert events list for the operations dashboard.
 */
import Link from "next/link";

import { BellOff } from "lucide-react";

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

import { formatAlertTime, type AlertEvent } from "./api";

/** Props for {@link RecentAlertsList}. */
export interface RecentAlertsListProps {
  /** Most recent alert events, newest first. */
  events: readonly AlertEvent[];
}

/** Displays fired alerting rules with links to the triggering run. */
export function RecentAlertsList({ events }: RecentAlertsListProps) {
  return (
    <section aria-label="Recent alerts" className="rounded-lg border bg-card p-4 text-card-foreground">
      <h2 className="mb-3 text-sm font-medium">Recent alerts</h2>

      {events.length === 0 ? (
        <Empty className="py-6">
          <EmptyHeader>
            <EmptyMedia variant="icon">
              <BellOff />
            </EmptyMedia>
            <EmptyTitle>No alerts</EmptyTitle>
          </EmptyHeader>
        </Empty>
      ) : (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Rule</TableHead>
              <TableHead>Definition</TableHead>
              <TableHead>Detail</TableHead>
              <TableHead>Time</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {events.map((evt) => (
              <TableRow key={evt.id}>
                <TableCell>
                  <Badge variant="outline">{evt.rule_name}</Badge>
                </TableCell>
                <TableCell>
                  <Link
                    href={`/runs?run=${encodeURIComponent(evt.run_id)}`}
                    className="font-medium hover:underline"
                  >
                    {evt.definition_name}
                  </Link>
                </TableCell>
                <TableCell className="text-xs text-muted-foreground">{evt.message}</TableCell>
                <TableCell className="text-xs text-muted-foreground tabular-nums">
                  {formatAlertTime(evt.triggered_at)}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
    </section>
  );
}
