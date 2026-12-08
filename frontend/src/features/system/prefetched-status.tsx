"use client";

import { BackendStatusBadge } from "./backend-status";

/**
 * Renders the live engine status badge in the sidebar footer. Because Studio is
 * exported as a static SPA, status is fetched directly from `/api/v1/version`
 * on the client.
 */
export function PrefetchedBackendStatus() {
  return <BackendStatusBadge />;
}
