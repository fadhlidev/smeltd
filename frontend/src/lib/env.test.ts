import { describe, expect, it, vi } from "vitest";

import { DEFAULT_SMELTD_API_URL, smeltdApiUrl } from "@/lib/env";

describe("smeltdApiUrl", () => {
  it("falls back to the local default when unset or empty", () => {
    vi.stubEnv("SMELTD_API_URL", undefined);
    expect(smeltdApiUrl()).toBe(DEFAULT_SMELTD_API_URL);
    vi.stubEnv("SMELTD_API_URL", "");
    expect(smeltdApiUrl()).toBe(DEFAULT_SMELTD_API_URL);
  });

  it("uses the env value and strips trailing slashes", () => {
    vi.stubEnv("SMELTD_API_URL", "http://backend:8080///");
    expect(smeltdApiUrl()).toBe("http://backend:8080");
  });

  it("is read on every call, not cached", () => {
    vi.stubEnv("SMELTD_API_URL", "http://a");
    expect(smeltdApiUrl()).toBe("http://a");
    vi.stubEnv("SMELTD_API_URL", "http://b");
    expect(smeltdApiUrl()).toBe("http://b");
  });
});
