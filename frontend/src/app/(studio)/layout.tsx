import { Suspense } from "react";

import { Skeleton } from "@/components/ui/skeleton";
import { AuthGate, UserMenu } from "@/features/auth";
import { StudioShell } from "@/features/shell";
import { PrefetchedBackendStatus } from "@/features/system/prefetched-status";

/**
 * Wraps every Studio area in the shell, with the signed-in user and the live
 * engine status in the sidebar footer. Pages show only once signed in (or
 * while sign-in is off).
 */
export default function StudioLayout({ children }: LayoutProps<"/">) {
  return (
    <StudioShell
      sidebarFooter={
        <>
          <UserMenu />
          <Suspense fallback={<Skeleton className="h-7 w-full" />}>
            <PrefetchedBackendStatus />
          </Suspense>
        </>
      }
    >
      <AuthGate>{children}</AuthGate>
    </StudioShell>
  );
}
