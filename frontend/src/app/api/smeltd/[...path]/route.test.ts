import { NextRequest } from "next/server";
import { describe, expect, it, vi } from "vitest";

vi.mock("@/lib/smeltd/proxy", () => ({
  SESSION_COOKIE: "smeltd_session",
  proxyToBackend: vi.fn(async (_req: Request, path: string[], session?: string) => Response.json({ path, session })),
}));

import * as route from "@/app/api/smeltd/[...path]/route";

/** Calls the `method` handler on `/runs/1` with request `init`. */
async function call(method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE", init: { headers?: Record<string, string> } = {}) {
  const res = await route[method](new NextRequest("http://s/api/smeltd/runs/1", init), {
    params: Promise.resolve({ path: ["runs", "1"] }),
  });
  return res.json();
}

describe("/api/smeltd/[...path]", () => {
  it("exports every method and passes the resolved path to the proxy", async () => {
    for (const method of ["GET", "POST", "PUT", "PATCH", "DELETE"] as const) {
      await expect(call(method)).resolves.toEqual({ path: ["runs", "1"] });
    }
  });

  it("passes the session cookie's token along", async () => {
    await expect(call("GET", { headers: { cookie: "smeltd_session=tok" } })).resolves.toEqual({
      path: ["runs", "1"],
      session: "tok",
    });
  });
});
