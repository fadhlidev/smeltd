import { Badge } from "@/components/ui/badge";
import type { BackendStatus } from "@/lib/smeltd/server";

/**
 * Pure presentation of the engine status: a badge with a dot and a few words,
 * coloured from the theme (destructive when offline, the reason in the tooltip).
 * Synchronous so it can be unit-tested; data loading lives in `BackendStatusBadge`.
 */
export function BackendStatusView({ status }: { status: BackendStatus }) {
  if (!status.ok) {
    return (
      <Badge role="status" variant="destructive" title={status.error}>
        <span aria-hidden className="size-2 rounded-full bg-current" />
        Engine offline
      </Badge>
    );
  }

  return (
    <Badge role="status" variant="secondary">
      <span aria-hidden className="size-2 rounded-full bg-primary" />
      {status.name} {status.version}
    </Badge>
  );
}
