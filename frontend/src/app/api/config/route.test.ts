import { describe, expect, it, vi } from "vitest";

vi.mock("next/server", () => ({ connection: vi.fn(async () => {}) }));

import { GET } from "@/app/api/config/route";

describe("GET /api/config", () => {
  it("answers the public API URL, read per request", async () => {
    vi.stubEnv("SMELTD_PUBLIC_API_URL", "http://localhost:8080/");
    await expect((await GET()).json()).resolves.toEqual({ public_api_url: "http://localhost:8080" });
    vi.stubEnv("SMELTD_PUBLIC_API_URL", undefined);
    await expect((await GET()).json()).resolves.toEqual({ public_api_url: null });
  });
});
