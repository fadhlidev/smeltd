import { describe, expectTypeOf, it } from "vitest";

import type { Answer, ApiPath, Body, Schema } from "@/lib/smeltd/api";

describe("API types", () => {
  it("names schemas", () => {
    expectTypeOf<Schema<"Version">>().toEqualTypeOf<{ name: string; version: string }>();
    expectTypeOf<Schema<"Severity">>().toEqualTypeOf<"error" | "warning">();
  });

  it("writes paths relative to the proxy", () => {
    expectTypeOf<"/version">().toExtend<ApiPath>();
    expectTypeOf<"/files/{path}">().toExtend<ApiPath>();
    expectTypeOf<"/api/v1/version">().not.toExtend<ApiPath>();
    expectTypeOf<"/nope">().not.toExtend<ApiPath>();
  });

  it("gives the success body of an operation", () => {
    expectTypeOf<Answer<"/version", "get">>().toEqualTypeOf<Schema<"Version">>();
    expectTypeOf<Answer<"/files", "get">>().toEqualTypeOf<Schema<"FileTree">>();
    expectTypeOf<Answer<"/runs", "post">>().toEqualTypeOf<Schema<"Started">>();
  });

  it("is never for a method the path lacks", () => {
    expectTypeOf<Answer<"/version", "post">>().toBeNever();
  });

  it("gives the request body of an operation", () => {
    expectTypeOf<Body<"/runs", "post">>().toEqualTypeOf<Schema<"RunRequest">>();
    expectTypeOf<Body<"/version", "get">>().toBeNever();
  });
});
