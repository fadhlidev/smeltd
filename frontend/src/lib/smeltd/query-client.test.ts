import { environmentManager } from "@tanstack/react-query";
import { afterEach, describe, expect, it } from "vitest";

import { STALE_TIME_MS, getQueryClient, makeQueryClient } from "@/lib/smeltd/query-client";

afterEach(() => environmentManager.setIsServer(() => typeof window === "undefined"));

describe("makeQueryClient", () => {
  it("sets the stale time and a single retry", () => {
    const queries = makeQueryClient().getDefaultOptions().queries;
    expect(queries?.staleTime).toBe(STALE_TIME_MS);
    expect(queries?.retry).toBe(1);
  });
});

describe("getQueryClient", () => {
  it("reuses one client in the browser", () => {
    environmentManager.setIsServer(() => false);
    expect(getQueryClient()).toBe(getQueryClient());
  });

  it("makes a fresh client per call on the server", () => {
    environmentManager.setIsServer(() => true);
    expect(getQueryClient()).not.toBe(getQueryClient());
  });
});
