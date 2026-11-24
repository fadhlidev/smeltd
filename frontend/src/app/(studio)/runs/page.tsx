import { Suspense } from "react";

import { Skeleton } from "@/components/ui/skeleton";
import { RunsPage } from "@/features/run-history";

/**
 * Runs: the run history and one run in full. The page reads its URL's
 * query, so it renders in the browser under a Suspense boundary.
 */
export default function Page() {
  return (
    <Suspense fallback={<Skeleton className="m-4 h-8" />}>
      <RunsPage />
    </Suspense>
  );
}
