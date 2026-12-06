import { Suspense } from "react";

import { Skeleton } from "@/components/ui/skeleton";
import { PluginsPage } from "@/features/plugins";

/**
 * Plugin Manager route (`/plugins`): install, enable/disable, uninstall WASM
 * plugins, and browse the registry catalog.
 */
export default function Page() {
  return (
    <Suspense fallback={<Skeleton className="m-4 h-8" />}>
      <PluginsPage />
    </Suspense>
  );
}
