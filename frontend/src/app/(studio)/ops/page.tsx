import { Suspense } from "react";

import { Skeleton } from "@/components/ui/skeleton";
import { OpsPage } from "@/features/ops";

/**
 * Operations dashboard route (`/ops`): SLA KPIs, daily run & duration trends,
 * top failing definitions, and recent alert events.
 */
export default function Page() {
  return (
    <Suspense fallback={<Skeleton className="m-4 h-8" />}>
      <OpsPage />
    </Suspense>
  );
}
