import { connection } from "next/server";

import { BackendStatusView } from "@/components/backend-status-view";
import { getBackendStatus } from "@/lib/smeltd/server";

/**
 * Live engine status badge (Server Component). It opts out of prerendering so it
 * always reflects the backend at request time. Phase 0.3 moves this to `useQuery`.
 */
export async function BackendStatusBadge() {
  await connection();
  return <BackendStatusView status={await getBackendStatus()} />;
}
