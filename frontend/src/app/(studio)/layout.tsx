import { Suspense } from "react";

import { Skeleton } from "@/components/ui/skeleton";
import { StudioShell } from "@/features/shell";
import { PrefetchedBackendStatus } from "@/features/system/prefetched-status";

/** Wraps every Studio area in the shell, with the live engine status in the sidebar footer. */
export default function StudioLayout({ children }: LayoutProps<"/">) {
  return (
    <StudioShell
      sidebarFooter={
        <Suspense fallback={<Skeleton className="h-7 w-full" />}>
          <PrefetchedBackendStatus />
        </Suspense>
      }
    >
      {children}
    </StudioShell>
  );
}
