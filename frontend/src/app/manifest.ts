import type { MetadataRoute } from "next";

/** Static export marker so `/manifest.webmanifest` is emitted at build time. */
export const dynamic = "force-static";

/** Charcoal, the kit's dark surface: the installed app's frame and splash. */
export const BRAND_SURFACE = "#1C1917";

/**
 * Web app manifest (`/manifest.webmanifest`), so Studio can be installed as
 * an app with the brand icons. Opens on the project list.
 */
export default function manifest(): MetadataRoute.Manifest {
  return {
    name: "smeltd Studio",
    short_name: "smeltd",
    description: "Design, run, and monitor smeltd pipelines and workflows",
    start_url: "/projects",
    display: "standalone",
    theme_color: BRAND_SURFACE,
    background_color: BRAND_SURFACE,
    icons: [
      { src: "/icons/icon-192.png", sizes: "192x192", type: "image/png" },
      { src: "/icons/icon-512.png", sizes: "512x512", type: "image/png" },
      { src: "/icons/icon-maskable-512.png", sizes: "512x512", type: "image/png", purpose: "maskable" },
    ],
  };
}
