import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";

import { describe, expect, it } from "vitest";

import { BRAND_FILES } from "./sources";

const root = join(import.meta.dirname, "..", "..", "..");
const kit = join(root, "..", "assets");

/** SHA-256 of a file's bytes. */
const hash = (path: string) => createHash("sha256").update(readFileSync(path)).digest("hex");

describe("brand files", () => {
  it("lists each copy once", () => {
    const targets = BRAND_FILES.map((f) => f.to);
    expect(new Set(targets).size).toBe(targets.length);
  });

  it.each(BRAND_FILES)("ships $to", ({ to }) => {
    expect(existsSync(join(root, to))).toBe(true);
  });

  // The kit sits outside frontend/, so a build from frontend/ alone skips this.
  it.skipIf(!existsSync(kit)).each(BRAND_FILES)("keeps $to identical to the kit's $from", ({ from, to }) => {
    expect(hash(join(root, to))).toBe(hash(join(kit, from)));
  });
});
