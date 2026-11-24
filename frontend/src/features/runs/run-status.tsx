import { Ban, CircleCheck, CircleX, Clock, Hourglass, LoaderCircle, type LucideIcon, Pause } from "lucide-react";

import { Badge } from "@/components/ui/badge";

/** How one run status shows. */
type Look = { icon: LucideIcon; word: string; variant: "secondary" | "destructive" | "outline"; spin?: boolean };

/** Icon, word and badge variant per run status. */
const LOOK: Record<string, Look> = {
  queued: { icon: Hourglass, word: "Queued", variant: "outline" },
  running: { icon: LoaderCircle, word: "Running", variant: "secondary", spin: true },
  paused: { icon: Pause, word: "Paused", variant: "outline" },
  cancelling: { icon: LoaderCircle, word: "Stopping", variant: "outline", spin: true },
  succeeded: { icon: CircleCheck, word: "Succeeded", variant: "secondary" },
  failed: { icon: CircleX, word: "Failed", variant: "destructive" },
  error: { icon: CircleX, word: "Failed", variant: "destructive" },
  cancelled: { icon: Ban, word: "Stopped", variant: "outline" },
  timed_out: { icon: Clock, word: "Timed out", variant: "destructive" },
};

/** `ms` as a short duration: `850 ms`, `12.3 s`, `4m 05s`. */
export function duration(ms: number): string {
  if (ms < 1000) return `${ms} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`;
  const s = Math.round(ms / 1000);
  return `${Math.floor(s / 60)}m ${String(s % 60).padStart(2, "0")}s`;
}

/**
 * A run's status as icon plus a short word, coloured by outcome. `detail`
 * (why it failed, how long it took) is the tooltip and part of the label.
 */
export function RunStatus({ status, detail }: { status: string; detail?: string | null }) {
  const look = LOOK[status] ?? { icon: Hourglass, word: status, variant: "outline" };
  const Icon = look.icon;
  return (
    <Badge
      variant={look.variant}
      role="status"
      aria-label={detail ? `${look.word}: ${detail}` : look.word}
      title={detail ?? undefined}
    >
      <Icon aria-hidden className={look.spin ? "animate-spin" : undefined} />
      {look.word}
    </Badge>
  );
}
