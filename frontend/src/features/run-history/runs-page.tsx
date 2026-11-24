"use client";

/**
 * The Runs page: the run history with its filters, or one run when the URL
 * names it (`?run=<id>`). Everything it shows comes from the URL, so links
 * to a filtered list or a run work from anywhere.
 */
import { useRouter, useSearchParams } from "next/navigation";

import { PageHeader } from "@/features/shell";

import { filterFromQuery, listHref, runFromQuery } from "./route";
import { RunFilters } from "./run-filters";
import { RunList } from "./run-list";
import { RunView } from "./run-view";

/** The list or the run the URL asks for, under the page header. */
export function RunsPage() {
  const query = useSearchParams();
  const router = useRouter();
  const filter = filterFromQuery(query);
  const runId = runFromQuery(query);

  return (
    <>
      <PageHeader title="Runs" />
      {runId ? (
        <RunView key={runId} runId={runId} filter={filter} />
      ) : (
        <>
          <RunFilters filter={filter} onChange={(next) => router.replace(listHref(next))} />
          <RunList filter={filter} />
        </>
      )}
    </>
  );
}
