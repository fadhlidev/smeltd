import { queryOptions } from "@tanstack/react-query";
import axios from "axios";

import type { Answer, Schema } from "@/lib/smeltd/api";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

/** Who Studio is signed in as, and whether this server asks to sign in at all. */
export type Me = Schema<"Me">;

/** What a user may do, weakest first. */
export type Role = Schema<"Role">;

/** Studio's own sign-in route: it keeps the session in an `httpOnly` cookie. */
export const SESSION_URL = "/api/session";

/** Query of `GET /auth/me`; never retried, so a 401 sends to sign-in at once. */
export const meQuery = queryOptions({
  queryKey: smeltdKeys.me(),
  queryFn: async ({ signal }) => (await http.get<Answer<"/auth/me", "get">>("/auth/me", { signal })).data,
  retry: false,
  staleTime: 60_000,
});

/** The HTTP status of a failed request, if it got an answer. */
export function statusOf(err: unknown): number | undefined {
  return axios.isAxiosError(err) ? err.response?.status : undefined;
}

/** The error code of a failed request's `{ error: { code } }` envelope, if any. */
export function codeOf(err: unknown): string | undefined {
  if (!axios.isAxiosError(err)) return undefined;
  const code = (err.response?.data as { error?: { code?: unknown } } | undefined)?.error?.code;
  return typeof code === "string" ? code : undefined;
}

/**
 * Signs in through Studio's session route; rejects with the backend's
 * answer (401 wrong login, 409 sign-in off) as an axios error.
 */
export async function signIn(user: string, password: string): Promise<{ user: string; role: Role }> {
  const login: Schema<"Login"> = { user, password };
  return (await http.post<{ user: string; role: Role }>(SESSION_URL, login, { baseURL: "" })).data;
}

/** Signs out: ends the session and removes Studio's cookie. */
export async function signOut(): Promise<void> {
  await http.delete(SESSION_URL, { baseURL: "" });
}

/**
 * A one-use ticket for a run's events socket (`POST /auth/ticket`), or
 * `null` while sign-in is off (409: the socket needs none then). Other
 * failures reject.
 */
export async function eventsTicket(signal?: AbortSignal): Promise<string | null> {
  try {
    return (await http.post<Answer<"/auth/ticket", "post">>("/auth/ticket", undefined, { signal })).data.ticket;
  } catch (err) {
    if (statusOf(err) === 409) return null;
    throw err;
  }
}
