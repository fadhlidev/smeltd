import { describe, expect, it } from "vitest";

import { smeltdKeys } from "@/lib/smeltd/query-keys";

describe("smeltdKeys", () => {
  it("nests every key under its parent so invalidation can target an area", () => {
    expect(smeltdKeys.all).toEqual(["smeltd"]);
    expect(smeltdKeys.system()).toEqual(["smeltd", "system"]);
    expect(smeltdKeys.version()).toEqual(["smeltd", "system", "version"]);
    expect(smeltdKeys.file("a.yaml")).toEqual(["smeltd", "files", "content", "a.yaml"]);
    expect(smeltdKeys.catalog("/nodes")).toEqual(["smeltd", "catalog", "/nodes"]);
  });
});
