import { afterEach, describe, expect, it, vi } from "vitest";

import {
  clearedCookie,
  isHttps,
  sessionCookie,
  sessionToken,
  signIn,
  signOut,
} from "@/lib/smeltd/session";

/** Installs a fetch mock answering with `res` and returns it. */
function mockFetch(res: () => Promise<Response>) {
  const fn = vi.fn(res);
  vi.stubGlobal("fetch", fn);
  return fn;
}

/** A sign-in request to Studio with `body`. */
function login(body: unknown, url = "http://studio/api/session", headers: Record<string, string> = {}) {
  return new Request(url, { method: "POST", headers, body: JSON.stringify(body) });
}

afterEach(() => vi.unstubAllGlobals());

describe("isHttps", () => {
  it("reads the URL, or the TLS proxy's forwarded scheme first", () => {
    expect(isHttps(new Request("https://s/"))).toBe(true);
    expect(isHttps(new Request("http://s/"))).toBe(false);
    expect(isHttps(new Request("http://s/", { headers: { "x-forwarded-proto": "https, http" } }))).toBe(true);
    expect(isHttps(new Request("https://s/", { headers: { "x-forwarded-proto": "http" } }))).toBe(false);
  });
});

describe("sessionCookie", () => {
  it("is httpOnly, strict, site-wide, and Secure only over HTTPS", () => {
    const at = new Date("2030-01-02T03:04:05Z");
    expect(sessionCookie("t k", at, false)).toBe(
      "smeltd_session=t%20k; Path=/; Expires=Wed, 02 Jan 2030 03:04:05 GMT; HttpOnly; SameSite=Strict",
    );
    expect(sessionCookie("t", at, true)).toMatch(/; Secure$/);
    expect(clearedCookie(false)).toMatch(/^smeltd_session=; Path=\/; Expires=Thu, 01 Jan 1970/);
  });
});

describe("sessionToken", () => {
  it("finds the session cookie among others", () => {
    const req = (cookie?: string) => new Request("http://s/", cookie ? { headers: { cookie } } : {});
    expect(sessionToken(req("a=1; smeltd_session=x%3Dy; b=2"))).toBe("x=y");
    expect(sessionToken(req("smeltd_session="))).toBeUndefined();
    expect(sessionToken(req("other=1"))).toBeUndefined();
    expect(sessionToken(req())).toBeUndefined();
  });
});

describe("signIn", () => {
  it("keeps the token in the cookie and answers who signed in", async () => {
    vi.stubEnv("SMELTD_API_URL", "http://backend:8080");
    const fetch = mockFetch(async () =>
      Response.json({ token: "tok", expires: "2030-01-02T03:04:05Z", user: "ana", role: "admin" }),
    );
    const res = await signIn(login({ user: "ana", password: "pw" }, "https://studio/api/session"));
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toEqual({ user: "ana", role: "admin" });
    const cookie = res.headers.get("set-cookie") ?? "";
    expect(cookie).toContain("smeltd_session=tok;");
    expect(cookie).toContain("Secure");
    const [url, init] = fetch.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("http://backend:8080/api/v1/auth/login");
    expect(init.body).toBe(JSON.stringify({ user: "ana", password: "pw" }));
  });

  it("relays a refusal untouched and sets no cookie", async () => {
    mockFetch(async () => Response.json({ error: { code: "wrong_login", message: "Wrong" } }, { status: 401 }));
    const res = await signIn(login({ user: "ana", password: "x" }));
    expect(res.status).toBe(401);
    expect(res.headers.get("set-cookie")).toBeNull();
    await expect(res.json()).resolves.toMatchObject({ error: { code: "wrong_login" } });
  });

  it("defaults the refusal's content type to JSON", async () => {
    mockFetch(async () => ({ ok: false, status: 409, body: null, headers: new Headers() }) as unknown as Response);
    const res = await signIn(login({}));
    expect(res.headers.get("content-type")).toBe("application/json");
  });

  it("answers 502 when the backend is unreachable", async () => {
    mockFetch(() => Promise.reject(new TypeError("fetch failed")));
    expect((await signIn(login({}))).status).toBe(502);
  });
});

describe("signOut", () => {
  it("ends the backend session and clears the cookie", async () => {
    vi.stubEnv("SMELTD_API_URL", "http://backend:8080");
    const fetch = mockFetch(async () => new Response(null, { status: 204 }));
    const req = new Request("http://studio/api/session", { method: "DELETE", headers: { cookie: "smeltd_session=tok" } });
    const res = await signOut(req);
    expect(res.status).toBe(204);
    expect(res.headers.get("set-cookie")).toMatch(/^smeltd_session=;/);
    const [url, init] = fetch.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("http://backend:8080/api/v1/auth/logout");
    expect(init.headers).toEqual({ authorization: "Bearer tok" });
  });

  it("clears the cookie even when the backend is down, and skips it without a session", async () => {
    const fetch = mockFetch(() => Promise.reject(new TypeError("down")));
    const req = new Request("http://s/", { method: "DELETE", headers: { cookie: "smeltd_session=tok" } });
    expect((await signOut(req)).status).toBe(204);
    fetch.mockClear();
    expect((await signOut(new Request("http://s/", { method: "DELETE" }))).status).toBe(204);
    expect(fetch).not.toHaveBeenCalled();
  });
});
