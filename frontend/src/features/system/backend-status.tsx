"use client";

import { useQuery } from "@tanstack/react-query";

import { backendStatusQuery } from "./api";
import { BackendStatusView } from "./backend-status-view";

/**
 * Live engine status badge. Reads the status query (prefetched on the server by the
 * page, so the first paint already has it) and re-polls it in the browser.
 */
export function BackendStatusBadge() {
  const { data } = useQuery(backendStatusQuery);
  if (!data) {
    return (
      <span role="status" className="text-sm text-muted-foreground">
        Connecting…
      </span>
    );
  }
  return <BackendStatusView status={data} />;
}
