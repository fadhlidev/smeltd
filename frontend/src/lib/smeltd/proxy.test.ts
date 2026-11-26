import { describe, expect, it, vi } from "vitest";

import {
  backendHeaders,
  buildTargetUrl,
  hasDotSegment,
  pickForwardHeaders,
  pickRelayHeaders,
  proxyTimeout,
  proxyToBackend,
  unreachableResponse,
} from "@/lib/smeltd/proxy";

describe("buildTargetUrl", () => {
  it("joins path segments under /api/v1 and keeps the query", () => {
    expect(buildTargetUrl("http://b:8080", ["runs", "42"], "?x=1").href).toBe(
      "http://b:8080/api/v1/runs/42?x=1",
    );
  });

  it("encodes slashes and spaces inside a segment", () => {
    expect(buildTargetUrl("http://b", ["a/b", "c d"], "").pathname).toBe("/api/v1/a%2Fb/c%20d");
  });

  it("handles an empty path", () => {
    expect(buildTargetUrl("http://b", [], "").href).toBe("http://b/api/v1/");
  });
});

describe("proxyTimeout", () => {
  it("gives imports longer than other requests", () => {
    expect(proxyTimeout(["import", "preview"])).toBeGreaterThan(proxyTimeout(["files"]));
    expect(proxyTimeout([])).toBe(proxyTimeout(["files"]));
  });
});

describe("hasDotSegment", () => {
  it("flags . and .. but not names that merely contain dots", () => {
    expect(hasDotSegment([".."])).toBe(true);
    expect(hasDotSegment(["runs", "."])).toBe(true);
    expect(hasDotSegment(["a..b", ".hidden", "v1.2"])).toBe(false);
    expect(hasDotSegment([])).toBe(false);
  });
});

describe("pickForwardHeaders", () => {
  it("keeps only allow-listed headers", () => {
    const out = pickForwardHeaders(
      new Headers({ "content-type": "text/yaml", authorization: "Bearer t", cookie: "s=1", host: "x" }),
    );
    expect(Object.fromEntries(out)).toEqual({ "content-type": "text/yaml", authorization: "Bearer t" });
  });

  it("returns empty headers when none match", () => {
    expect([...pickForwardHeaders(new Headers({ cookie: "a" }))]).toEqual([]);
  });

  it("passes the conditional headers a file change is based on", () => {
    const out = pickForwardHeaders(new Headers({ "if-match": '"a"', "if-none-match": "*" }));
    expect(Object.fromEntries(out)).toEqual({ "if-match": '"a"', "if-none-match": "*" });
  });
});

describe("backendHeaders", () => {
  it("sends the session as a bearer token", () => {
    expect(backendHeaders(new Headers(), "s1").get("authorization")).toBe("Bearer s1");
  });

  it("keeps an Authorization the request brought itself", () => {
    expect(backendHeaders(new Headers({ authorization: "Bearer api" }), "s1").get("authorization")).toBe("Bearer api");
  });

  it("adds nothing without a session", () => {
    expect(backendHeaders(new Headers(), undefined).has("authorization")).toBe(false);
    expect(backendHeaders(new Headers(), "").has("authorization")).toBe(false);
  });
});

describe("pickRelayHeaders", () => {
  it("keeps content-type and the ETag, drops the rest", () => {
    const out = pickRelayHeaders(new Headers({ "content-type": "text/plain", etag: '"e"', "set-cookie": "s=1" }));
    expect(Object.fromEntries(out)).toEqual({ "content-type": "text/plain", etag: '"e"' });
  });

  it("defaults content-type to JSON and adds no ETag the backend didn't send", () => {
    expect(Object.fromEntries(pickRelayHeaders(new Headers()))).toEqual({ "content-type": "application/json" });
  });
});

describe("unreachableResponse", () => {
  it("uses the backend error envelope with 502", async () => {
    const res = unreachableResponse();
    expect(res.status).toBe(502);
    await expect(res.json()).resolves.toMatchObject({ error: { code: "backend_unreachable" } });
  });
});

describe("proxyToBackend", () => {
  /** Installs a fetch mock answering with `res` and returns it. */
  function mockFetch(res: () => Promise<Response>) {
    const fn = vi.fn(res);
    vi.stubGlobal("fetch", fn);
    return fn;
  }

  it("forwards POST body, method and headers, and relays status", async () => {
    vi.stubEnv("SMELTD_API_URL", "http://backend:8080");
    const fetch = mockFetch(async () => Response.json({ status: "succeeded" }, { status: 201 }));
    const req = new Request("http://studio/api/smeltd/runs?dry=1", {
      method: "POST",
      headers: { "content-type": "text/yaml", cookie: "secret" },
      body: "kind: Pipeline",
    });

    const res = await proxyToBackend(req, ["runs"]);

    expect(res.status).toBe(201);
    await expect(res.json()).resolves.toEqual({ status: "succeeded" });
    const [url, init] = fetch.mock.calls[0] as unknown as [URL, RequestInit];
    expect(url.href).toBe("http://backend:8080/api/v1/runs?dry=1");
    expect(init.method).toBe("POST");
    expect(new TextDecoder().decode(init.body as ArrayBuffer)).toBe("kind: Pipeline");
    expect((init.headers as Headers).get("cookie")).toBeNull();
  });

  it("sends no body for GET and defaults content-type to JSON", async () => {
    // Real backends may omit content-type; a stub avoids Response's auto text/plain.
    const fetch = mockFetch(async () => ({ body: null, status: 200, headers: new Headers() }) as unknown as Response);
    const res = await proxyToBackend(new Request("http://studio/api/smeltd/version"), ["version"]);
    expect((fetch.mock.calls[0] as unknown as [URL, RequestInit])[1].body).toBeUndefined();
    expect(res.headers.get("content-type")).toBe("application/json");
  });

  it("relays backend error statuses untouched", async () => {
    mockFetch(async () => Response.json({ error: { code: "invalid_definition" } }, { status: 422 }));
    const res = await proxyToBackend(new Request("http://s/x", { method: "POST", body: "" }), ["validate"]);
    expect(res.status).toBe(422);
  });

  it("rejects dot segments with 400 before calling the backend", async () => {
    const fetch = mockFetch(async () => Response.json({}));
    const res = await proxyToBackend(new Request("http://s/x"), ["..", "healthz"]);
    expect(res.status).toBe(400);
    await expect(res.json()).resolves.toMatchObject({ error: { code: "invalid_path" } });
    expect(fetch).not.toHaveBeenCalled();
  });

  it("signs the request in with the session", async () => {
    const fetch = mockFetch(async () => Response.json({}));
    await proxyToBackend(new Request("http://s/x"), ["files"], "tok");
    expect(((fetch.mock.calls[0] as unknown as [URL, RequestInit])[1].headers as Headers).get("authorization")).toBe(
      "Bearer tok",
    );
  });

  it("turns network failures into 502", async () => {
    mockFetch(() => Promise.reject(new TypeError("fetch failed")));
    const res = await proxyToBackend(new Request("http://s/x"), ["version"]);
    expect(res.status).toBe(502);
  });
});
