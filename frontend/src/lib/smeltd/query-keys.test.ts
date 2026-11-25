import { describe, expect, it } from "vitest";

import { smeltdKeys } from "@/lib/smeltd/query-keys";

describe("smeltdKeys", () => {
  it("nests every key under its parent so invalidation can target an area", () => {
    expect(smeltdKeys.all).toEqual(["smeltd"]);
    expect(smeltdKeys.system()).toEqual(["smeltd", "system"]);
    expect(smeltdKeys.version()).toEqual(["smeltd", "system", "version"]);
    expect(smeltdKeys.file("a.yaml")).toEqual(["smeltd", "files", "content", "a.yaml"]);
    expect(smeltdKeys.catalog("/nodes")).toEqual(["smeltd", "catalog", "/nodes"]);
    expect(smeltdKeys.tables("wh")).toEqual(["smeltd", "connections", "tables", "wh"]);
    expect(smeltdKeys.fields("d", "n", null, true)).toEqual(["smeltd", "fields", "d", "n", null, true]);
    expect(smeltdKeys.validation("d")).toEqual(["smeltd", "validation", "d"]);
    expect(smeltdKeys.environments()).toEqual(["smeltd", "environments"]);
    expect(smeltdKeys.notification("ops")).toEqual(["smeltd", "notifications", "detail", "ops"]);
    expect(smeltdKeys.run("r1")).toEqual(["smeltd", "runs", "detail", "r1"]);
    expect(smeltdKeys.runLive("r1")).toEqual(["smeltd", "runs", "live", "r1"]);
    expect(smeltdKeys.runLogs("r1")).toEqual(["smeltd", "runs", "logs", "r1"]);
    expect(smeltdKeys.preview({ node: "a" })).toEqual(["smeltd", "preview", { node: "a" }]);
    expect(smeltdKeys.config()).toEqual(["smeltd", "config"]);
  });
});
