import { Suspense } from "react";

import { Skeleton } from "@/components/ui/skeleton";
import { QualityPage } from "@/features/quality";

/**
 * Data Quality & AI Assist route (`/quality`).
 */
export default function Page() {
  return (
    <Suspense fallback={<Skeleton className="m-4 h-8" />}>
      <QualityPage />
    </Suspense>
  );
}
