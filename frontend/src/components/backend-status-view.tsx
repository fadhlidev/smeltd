import type { BackendStatus } from "@/lib/smeltd/server";

/**
 * Pure presentation of the engine status: a coloured dot and a few words.
 * It is synchronous so it can be unit-tested; data loading lives in `BackendStatusBadge`.
 */
export function BackendStatusView({ status }: { status: BackendStatus }) {
  if (!status.ok) {
    return (
      <span
        role="status"
        title={status.error}
        className="inline-flex items-center gap-2 rounded-full border border-red-500/40 px-3 py-1 text-sm text-red-500"
      >
        <span aria-hidden className="size-2 rounded-full bg-red-500" />
        Engine offline
      </span>
    );
  }

  return (
    <span
      role="status"
      className="inline-flex items-center gap-2 rounded-full border border-emerald-500/40 px-3 py-1 text-sm text-emerald-500"
    >
      <span aria-hidden className="size-2 rounded-full bg-emerald-500" />
      {status.name} {status.version}
    </span>
  );
}
