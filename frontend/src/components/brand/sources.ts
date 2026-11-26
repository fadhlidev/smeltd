/**
 * Which files of the brand kit (`../assets`, at the repo root) Studio ships
 * and where their copies live. The container image is built from
 * `frontend/` alone, so the kit can't be read at build time; `bun run
 * brand:sync` copies these and a test keeps the copies identical.
 */

/** One shipped brand file: its path in the kit and its copy's path in `frontend/`. */
export type BrandFile = { from: string; to: string };

/** Every brand file Studio uses. */
export const BRAND_FILES: readonly BrandFile[] = [
  { from: "icons/favicon.ico", to: "src/app/favicon.ico" },
  { from: "icons/favicon.svg", to: "src/app/icon.svg" },
  { from: "icons/apple-touch-icon.png", to: "src/app/apple-icon.png" },
  { from: "social/og-image.png", to: "src/app/opengraph-image.png" },
  { from: "social/og-image.png", to: "src/app/twitter-image.png" },
  { from: "icons/icon-192.png", to: "public/icons/icon-192.png" },
  { from: "icons/icon-512.png", to: "public/icons/icon-512.png" },
  { from: "icons/icon-maskable-512.png", to: "public/icons/icon-maskable-512.png" },
  { from: "svg/symbol/smeltd-symbol-light-transparent.svg", to: "src/components/brand/symbol-light.svg" },
  { from: "svg/symbol/smeltd-symbol-dark-transparent.svg", to: "src/components/brand/symbol-dark.svg" },
  { from: "svg/logo/smeltd-logo-light-transparent.svg", to: "src/components/brand/logo-light.svg" },
  { from: "svg/logo/smeltd-logo-dark-transparent.svg", to: "src/components/brand/logo-dark.svg" },
];
