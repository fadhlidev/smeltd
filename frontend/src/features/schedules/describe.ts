/**
 * Plain-English text for cron patterns and fire times, shown while the
 * user types (before the engine's preview answers).
 */
import cronstrue from "cronstrue";
import { format, parseISO } from "date-fns";

/**
 * `pattern` in plain English, 24-hour clock; `null` when it can't be read
 * (the engine's preview then says why).
 */
export function describeCron(pattern: string): string | null {
  const p = pattern.trim();
  if (p === "") return null;
  try {
    return cronstrue.toString(p, { use24HourTimeFormat: true, throwExceptionOnParseError: true });
  } catch {
    return null;
  }
}

/**
 * A fire time from the API (RFC 3339 with the schedule's offset) as the
 * schedule's wall clock reads it, e.g. `Wed 25 Nov 2026, 02:00`. The
 * offset is dropped on purpose: the time shown is the one in the
 * schedule's zone, not the viewer's.
 */
export function wallTime(rfc3339: string): string {
  return format(parseISO(wallPart(rfc3339)), "EEE d MMM yyyy, HH:mm");
}

/** The date and time of `rfc3339` without its offset. */
function wallPart(rfc3339: string): string {
  return rfc3339.slice(0, 19);
}

/** The calendar day of a fire time on the schedule's wall clock, as a local `Date` at midnight. */
export function wallDay(rfc3339: string): Date {
  return parseISO(rfc3339.slice(0, 10));
}
