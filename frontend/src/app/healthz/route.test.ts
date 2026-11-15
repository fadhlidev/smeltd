import { describe, expect, it } from "vitest";

import { GET } from "@/app/healthz/route";

describe("GET /healthz", () => {
  it("answers 200 ok without touching the backend", async () => {
    const res = GET();
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toEqual({ status: "ok" });
  });
});
