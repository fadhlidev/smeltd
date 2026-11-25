import { afterEach, describe, expect, it, vi } from "vitest";

import { go, safeNext, signInUrl } from "./navigate";

afterEach(() => vi.unstubAllGlobals());

describe("signInUrl", () => {
  it("comes back to the page afterwards", () => {
    expect(signInUrl("/runs?status=failed")).toBe("/login?next=%2Fruns%3Fstatus%3Dfailed");
  });

  it("needs no way back from the root or the sign-in page itself", () => {
    expect(signInUrl("/")).toBe("/login");
    expect(signInUrl("/login?next=%2Fx")).toBe("/login");
  });

  it("defaults to the current page", () => {
    expect(signInUrl()).toBe("/login");
  });
});

describe("safeNext", () => {
  it("keeps paths on this site", () => {
    expect(safeNext("/runs?x=1")).toBe("/runs?x=1");
  });

  it("refuses anything that could leave the site", () => {
    for (const next of [null, "", "https://evil.test", "//evil.test", "/\\evil.test", "runs"]) {
      expect(safeNext(next)).toBe("/projects");
    }
  });
});

describe("go", () => {
  it("loads the page", () => {
    const assign = vi.fn();
    vi.stubGlobal("location", { ...window.location, assign });
    go("/login");
    expect(assign).toHaveBeenCalledWith("/login");
  });
});
