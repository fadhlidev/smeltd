import fc from "fast-check";
import { describe, expect, it } from "vitest";

import type { Role } from "./api";
import { allows, meAllows } from "./roles";

const ROLES: Role[] = ["viewer", "editor", "admin"];

describe("allows", () => {
  it("ranks viewer < editor < admin", () => {
    expect(allows("viewer", "viewer")).toBe(true);
    expect(allows("viewer", "editor")).toBe(false);
    expect(allows("editor", "editor")).toBe(true);
    expect(allows("editor", "admin")).toBe(false);
    expect(allows("admin", "viewer")).toBe(true);
  });

  it("is a total order: reflexive and transitive", () => {
    const role = fc.constantFrom(...ROLES);
    fc.assert(
      fc.property(role, role, role, (a, b, c) => {
        expect(allows(a, a)).toBe(true);
        expect(allows(a, b) || allows(b, a)).toBe(true);
        if (allows(a, b) && allows(b, c)) expect(allows(a, c)).toBe(true);
      }),
    );
  });
});

describe("meAllows", () => {
  it("allows while unknown, then follows the role", () => {
    expect(meAllows(undefined, "admin")).toBe(true);
    expect(meAllows({ enabled: true, user: "v", role: "viewer" }, "editor")).toBe(false);
    expect(meAllows({ enabled: false, role: "admin" }, "admin")).toBe(true);
  });
});
