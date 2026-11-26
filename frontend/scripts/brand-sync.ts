/**
 * Copies the brand files Studio ships from the kit at `../assets` into
 * `frontend/` (see `src/components/brand/sources.ts`). Run after the kit
 * changes: `bun run brand:sync`.
 */
import { copyFileSync, mkdirSync } from "node:fs";
import { dirname, join } from "node:path";

import { BRAND_FILES } from "../src/components/brand/sources";

const root = join(import.meta.dirname, "..");
const kit = join(root, "..", "assets");

for (const { from, to } of BRAND_FILES) {
  const dest = join(root, to);
  mkdirSync(dirname(dest), { recursive: true });
  copyFileSync(join(kit, from), dest);
  console.log(`${from} -> ${to}`);
}
