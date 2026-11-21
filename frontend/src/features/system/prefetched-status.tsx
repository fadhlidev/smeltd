import { HydrationBoundary, dehydrate } from "@tanstack/react-query";
import { connection } from "next/server";

import { makeQueryClient } from "@/lib/smeltd/query-client";
import { getBackendStatus } from "@/lib/smeltd/server";

import { backendStatusQuery } from "./api";
import { BackendStatusBadge } from "./backend-status";

/**
 * Server Component: prefetches the engine status at request time and hands it to
 * the client badge, which keeps it fresh. Render it inside a Suspense boundary so
 * the rest of the page still prerenders.
 */
export async function PrefetchedBackendStatus() {
  await connection();
  const queryClient = makeQueryClient();
  await queryClient.prefetchQuery({ queryKey: backendStatusQuery.queryKey, queryFn: getBackendStatus });
  return (
    <HydrationBoundary state={dehydrate(queryClient)}>
      <BackendStatusBadge />
    </HydrationBoundary>
  );
}
