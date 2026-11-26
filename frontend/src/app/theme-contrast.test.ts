import { readFileSync } from "node:fs";
import { join } from "node:path";

import { wcagContrast } from "culori";
import { describe, expect, it } from "vitest";

const css = readFileSync(join(import.meta.dirname, "globals.css"), "utf8");

/** The custom properties declared in the first `selector { ... }` block of globals.css. */
function tokens(selector: string): Record<string, string> {
  const start = css.indexOf(`${selector} {`);
  const body = css.slice(start, css.indexOf("}", start));
  return Object.fromEntries([...body.matchAll(/--([\w-]+):\s*([^;]+);/g)].map((m) => [m[1], m[2].trim()]));
}

const modes = { light: tokens(":root"), dark: tokens(".dark") };

describe.each(Object.entries(modes))("%s theme", (_, t) => {
  it("uses the brand orange as primary", () => {
    expect(t.primary).toBe("oklch(0.705 0.187 47.6)");
    expect(t["sidebar-primary"]).toBe(t.primary);
  });

  it.each([
    ["primary-foreground", "primary"],
    ["sidebar-primary-foreground", "sidebar-primary"],
    ["foreground", "background"],
  ])("keeps %s on %s readable (WCAG AA text, 4.5:1)", (fg, bg) => {
    expect(wcagContrast(t[fg], t[bg])).toBeGreaterThanOrEqual(4.5);
  });

  it("shows the focus ring against the background (WCAG AA UI, 3:1)", () => {
    expect(wcagContrast(t.ring, t.background)).toBeGreaterThanOrEqual(3);
  });
});
