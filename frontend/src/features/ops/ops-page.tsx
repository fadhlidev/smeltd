"use client";

/**
 * Operations dashboard page: SLA KPIs, daily duration & outcome trends,
 * top failing definitions, and recent alert events.
 */
import { useState } from "react";

import { useQuery } from "@tanstack/react-query";
import { AlertCircle, RefreshCw } from "lucide-react";

import { Button } from "@/components/ui/button";
import { Empty, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Skeleton } from "@/components/ui/skeleton";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { PageHeader } from "@/features/shell";
import { errorMessage } from "@/lib/smeltd/http";

import { OPS_WINDOWS, opsSummaryQuery, type OpsWindow } from "./api";
import { RecentAlertsList } from "./recent-alerts-list";
import { SlaCards } from "./sla-cards";
import { TopFailuresTable } from "./top-failures-table";
import { TrendChart } from "./trend-chart";

/** Main Studio Operations Dashboard under `/ops`. */
export function OpsPage() {
  const [days, setDays] = useState<OpsWindow>(7);
  const query = useQuery(opsSummaryQuery(days));

  const controls = (
    <div className="flex items-center gap-2">
      <div className="flex items-center gap-1" role="group" aria-label="Time window">
        {OPS_WINDOWS.map((win) => (
          <Button
            key={win}
            type="button"
            size="sm"
            variant={days === win ? "secondary" : "ghost"}
            onClick={() => setDays(win)}
          >
            {win}d
          </Button>
        ))}
      </div>
      <Tooltip>
        <TooltipTrigger asChild>
          <Button
            type="button"
            size="icon"
            variant="outline"
            aria-label="Refresh"
            onClick={() => void query.refetch()}
          >
            <RefreshCw className={query.isFetching ? "size-4 animate-spin" : "size-4"} />
          </Button>
        </TooltipTrigger>
        <TooltipContent>Refresh</TooltipContent>
      </Tooltip>
    </div>
  );

  return (
    <>
      <PageHeader title="Ops" action={controls} />
      <main className="flex flex-1 flex-col gap-6 p-4 md:p-6">
        {query.isPending ? (
          <div className="flex flex-col gap-4" aria-label="Loading operations summary">
            <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
              {Array.from({ length: 4 }, (_, i) => (
                <Skeleton key={i} className="h-24 w-full rounded-lg" />
              ))}
            </div>
            <Skeleton className="h-52 w-full rounded-lg" />
            <Skeleton className="h-44 w-full rounded-lg" />
          </div>
        ) : query.isError ? (
          <Empty>
            <EmptyHeader>
              <EmptyMedia variant="icon">
                <AlertCircle />
              </EmptyMedia>
              <EmptyTitle>{errorMessage(query.error)}</EmptyTitle>
            </EmptyHeader>
            <Button type="button" onClick={() => void query.refetch()}>
              Retry
            </Button>
          </Empty>
        ) : (
          <>
            <SlaCards sla={query.data.sla} />
            <TrendChart points={query.data.daily_trends} />
            <div className="grid gap-6 lg:grid-cols-2">
              <TopFailuresTable items={query.data.top_failures} />
              <RecentAlertsList events={query.data.recent_alerts} />
            </div>
          </>
        )}
      </main>
    </>
  );
}
