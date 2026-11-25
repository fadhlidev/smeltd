import "server-only";

import { smeltdApiUrl } from "@/lib/env";

import type { Schema } from "./api";
import { SESSION_COOKIE, unreachableResponse } from "./proxy";

/** Upper bound for a sign-in: the backend checks the password slowly on purpose. */
const SESSION_TIMEOUT_MS = 15_000;

/** What Studio answers a sign-in with: who, never the token (that stays in the cookie). */
export type SignedInAs = Pick<Schema<"SignedIn">, "user" | "role">;

/** True when the browser reached Studio over HTTPS (directly or through a TLS proxy). */
export function isHttps(req: Request): boolean {
  const forwarded = req.headers.get("x-forwarded-proto")?.split(",")[0]?.trim();
  return (forwarded ?? new URL(req.url).protocol.replace(/:$/, "")) === "https";
}

/**
 * The `Set-Cookie` value keeping `token` until `expires`: `httpOnly` so page
 * scripts never read it, `SameSite=Strict` so other sites can't send it,
 * `Secure` over HTTPS.
 */
export function sessionCookie(token: string, expires: Date, secure: boolean): string {
  const parts = [
    `${SESSION_COOKIE}=${encodeURIComponent(token)}`,
    "Path=/",
    `Expires=${expires.toUTCString()}`,
    "HttpOnly",
    "SameSite=Strict",
  ];
  if (secure) parts.push("Secure");
  return parts.join("; ");
}

/** The `Set-Cookie` value removing the session cookie. */
export function clearedCookie(secure: boolean): string {
  return sessionCookie("", new Date(0), secure);
}

/** The session token in `req`'s cookie, if any. */
export function sessionToken(req: Request): string | undefined {
  for (const part of req.headers.get("cookie")?.split(";") ?? []) {
    const [name, ...value] = part.trim().split("=");
    if (name === SESSION_COOKIE) {
      const token = decodeURIComponent(value.join("="));
      return token || undefined;
    }
  }
  return undefined;
}

/**
 * Signs in with the `{ user, password }` body of `req` (`POST /auth/login`).
 * On success the session token goes into the cookie and the answer names
 * the user and role; any refusal (401 wrong login, 409 sign-in off, 422)
 * is relayed as the backend sent it. Never throws: an unreachable backend
 * gets a 502 envelope.
 */
export async function signIn(req: Request): Promise<Response> {
  try {
    const res = await fetch(`${smeltdApiUrl()}/api/v1/auth/login`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: await req.text(),
      signal: AbortSignal.timeout(SESSION_TIMEOUT_MS),
    });
    if (!res.ok) {
      return new Response(res.body, {
        status: res.status,
        headers: { "content-type": res.headers.get("content-type") ?? "application/json" },
      });
    }
    const body = (await res.json()) as Schema<"SignedIn">;
    const answer: SignedInAs = { user: body.user, role: body.role };
    return Response.json(answer, {
      headers: { "set-cookie": sessionCookie(body.token, new Date(body.expires), isHttps(req)) },
    });
  } catch {
    return unreachableResponse();
  }
}

/**
 * Signs out: ends the session on the backend (best effort, `POST
 * /auth/logout`) and removes the cookie either way. Always 204.
 */
export async function signOut(req: Request): Promise<Response> {
  const token = sessionToken(req);
  if (token) {
    try {
      await fetch(`${smeltdApiUrl()}/api/v1/auth/logout`, {
        method: "POST",
        headers: { authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(SESSION_TIMEOUT_MS),
      });
    } catch {
      // The cookie goes anyway; the session ends by itself when it expires.
    }
  }
  return new Response(null, { status: 204, headers: { "set-cookie": clearedCookie(isHttps(req)) } });
}
