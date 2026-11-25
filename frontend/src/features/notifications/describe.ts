/** Short words about a notification for the list: where it goes and when it last sent. */
import type { Notification } from "./api";

/** Words for each webhook body format. */
const FORMAT: Record<string, string> = { json: "JSON", slack: "Slack", teams: "Teams", text: "Text" };

/** Where a notification goes, in a few words: `Slack webhook`, `Email to a@x, b@x`. */
export function destination(n: Notification): string {
  const c = n.channel;
  if (c.type === "email") return `Email to ${c.to.join(", ")}`;
  return c.body ? "Webhook (custom body)" : `${FORMAT[c.format ?? "json"]} webhook`;
}

/** A UTC timestamp as `25 Nov 2026, 19:00 UTC`; text that isn't a time stays as is. */
export function utcTime(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const date = d.toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
  const time = d.toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit", hour12: false, timeZone: "UTC" });
  return `${date}, ${time} UTC`;
}
