import { describe, expect, it, vi } from "vitest";

vi.mock("@/lib/smeltd/proxy", () => ({
  proxyToBackend: vi.fn(async (_req: Request, path: string[]) => Response.json({ path })),
}));

import * as route from "@/app/api/smeltd/[...path]/route";

describe("/api/smeltd/[...path]", () => {
  it("exports every method and passes the resolved path to the proxy", async () => {
    for (const method of ["GET", "POST", "PUT", "PATCH", "DELETE"] as const) {
      const handler = route[method];
      const res = await handler(new Request("http://s/api/smeltd/runs/1") as never, {
        params: Promise.resolve({ path: ["runs", "1"] }),
      });
      await expect(res.json()).resolves.toEqual({ path: ["runs", "1"] });
    }
  });
});
