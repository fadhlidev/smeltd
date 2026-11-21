import { describe, expect, it } from "vitest";

import { smeltdKeys } from "@/lib/smeltd/query-keys";

describe("smeltdKeys", () => {
  it("nests every key under its parent so invalidation can target an area", () => {
    expect(smeltdKeys.all).toEqual(["smeltd"]);
    expect(smeltdKeys.system()).toEqual(["smeltd", "system"]);
    expect(smeltdKeys.version()).toEqual(["smeltd", "system", "version"]);
  });
});
