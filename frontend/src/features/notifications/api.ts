/**
 * Notifications through the engine API: list them with what each last sent
 * (`GET /notifications`), read one with its ETag, save (`PUT`) or delete
 * it, and send a test (`POST /notifications/test`) without saving.
 */
import { queryOptions } from "@tanstack/react-query";

import type { Answer, Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

/** How a run ended: what a notification can be sent for. */
export type RunEvent = Schema<"Event">;

/** A webhook channel. */
export type WebhookChannel = Omit<Schema<"Webhook">, "body"> & {
  type: "webhook";
  /** Custom JSON body (the API document types it as a bare object). */
  body?: Record<string, unknown> | null;
};

/** An email channel. */
export type EmailChannel = Schema<"Email"> & { type: "email" };

/**
 * One notification file (`enabled` has a default, so it may be left out
 * like the file leaves it out).
 */
export type Notification = Omit<Schema<"Notification">, "enabled" | "channel"> & {
  enabled?: boolean;
  channel: WebhookChannel | EmailChannel;
};

/** One row of the list: the notification (`null` when broken) and what it last sent. */
export type NotificationSummary = Omit<Schema<"NotificationSummary">, "notification"> & {
  notification?: Notification | null;
};

/** What a notification last sent. */
export type LastSent = Schema<"LastSent">;

/** Answer of a test send. */
export type TestSent = Schema<"TestSent">;

/** URL of the notification `name`. */
function notificationUrl(name: string): string {
  return `/notifications/${encodeURIComponent(name)}`;
}

/** The project's notifications, by name, with what each last sent. */
export const notificationsQuery = queryOptions({
  queryKey: smeltdKeys.notifications(),
  queryFn: async ({ signal }) =>
    (await http.get<Answer<"/notifications", "get">>("/notifications", { signal })).data
      .notifications as NotificationSummary[],
  // What was last sent changes as runs end.
  refetchInterval: 10_000,
});

/** Query for the notification `name` with its ETag and problems. */
export function notificationQuery(name: string) {
  return queryOptions({
    queryKey: smeltdKeys.notification(name),
    queryFn: async ({ signal }) => {
      const res = await http.get<Answer<"/notifications/{name}", "get">>(notificationUrl(name), { signal });
      return res.data as Omit<typeof res.data, "notification"> & { notification?: Notification | null };
    },
  });
}

/**
 * Saves `notification` as `name`. With `etag` it replaces that revision
 * (`If-Match`); without one it only creates (a taken name answers 412).
 */
export async function saveNotification(name: string, notification: Notification, etag: string | null) {
  const res = await http.put<Answer<"/notifications/{name}", "put">>(notificationUrl(name), notification, {
    headers: etag ? { "If-Match": etag } : { "If-None-Match": "*" },
  });
  return res.data;
}

/** Deletes the notification `name` the user just confirmed, whatever its revision. */
export async function deleteNotification(name: string): Promise<void> {
  await http.delete(notificationUrl(name), { headers: { "If-Match": "*" } });
}

/**
 * Sends `notification` now about a made-up run that ended with `event`.
 * Not reaching the service is an answer (`ok: false`), not a rejection.
 */
export async function testNotification(name: string, notification: Notification, event: RunEvent): Promise<TestSent> {
  const body = { name: name || null, notification, event };
  return (await http.post<Answer<"/notifications/test", "post">>("/notifications/test", body)).data;
}
