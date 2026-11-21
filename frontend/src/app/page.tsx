import { HydrationBoundary, dehydrate } from "@tanstack/react-query";
import { connection } from "next/server";
import { Suspense } from "react";

import { BackendStatusBadge, backendStatusQuery } from "@/features/system";
import { makeQueryClient } from "@/lib/smeltd/query-client";
import { getBackendStatus } from "@/lib/smeltd/server";

/**
 * Prefetches the engine status on the server at request time and hands it to the
 * client badge, which keeps it fresh. Streamed inside a Suspense boundary so the
 * rest of the page still prerenders.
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

/** Studio home. Placeholder until the canvas lands in Phase 2. */
export default function Home() {
  return (
    <main className="mx-auto flex w-full max-w-3xl flex-1 flex-col gap-8 px-8 py-24">
      <h1 className="text-4xl font-semibold tracking-tight">Smeltd Studio</h1>
      <Suspense fallback={<span role="status" className="text-sm text-zinc-500">Connecting…</span>}>
        <PrefetchedBackendStatus />
      </Suspense>
    </main>
  );
}
