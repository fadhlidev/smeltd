import { describe, expect, it } from "vitest";

import { NAV_ITEMS, isActive } from "@/features/shell";

describe("NAV_ITEMS", () => {
  it("lists the nine areas in sidebar order with unique links", () => {
    expect(NAV_ITEMS.map((item) => item.label)).toEqual([
      "Projects",
      "Runs",
      "Ops",
      "Quality",
      "Schedules",
      "Notifications",
      "Connections",
      "Plugins",
      "Settings",
    ]);
    expect(new Set(NAV_ITEMS.map((item) => item.href)).size).toBe(NAV_ITEMS.length);
  });
});

describe("isActive", () => {
  it("matches the page and pages below it", () => {
    expect(isActive("/runs", "/runs")).toBe(true);
    expect(isActive("/runs/42", "/runs")).toBe(true);
  });

  it("does not match siblings that share a prefix or other areas", () => {
    expect(isActive("/runsx", "/runs")).toBe(false);
    expect(isActive("/projects", "/runs")).toBe(false);
    expect(isActive("/", "/runs")).toBe(false);
  });
});
