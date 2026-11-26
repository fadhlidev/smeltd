import { existsSync } from "node:fs";
import { join } from "node:path";

import { describe, expect, it } from "vitest";

import manifest, { BRAND_SURFACE } from "./manifest";

describe("manifest", () => {
  it("names the app and opens on projects", () => {
    const m = manifest();
    expect(m.name).toBe("Smeltd Studio");
    expect(m.start_url).toBe("/projects");
    expect(m.theme_color).toBe(BRAND_SURFACE);
    expect(m.background_color).toBe(BRAND_SURFACE);
  });

  it("points at icons that exist in public/, one of them maskable", () => {
    const icons = manifest().icons ?? [];
    expect(icons.filter((i) => i.purpose === "maskable")).toHaveLength(1);
    for (const icon of icons) {
      expect(existsSync(join(import.meta.dirname, "..", "..", "public", icon.src))).toBe(true);
    }
  });
});
