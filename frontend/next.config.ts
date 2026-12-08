import type { NextConfig } from "next";

const isExport = process.env.NODE_ENV === "production";
const devBackend = (process.env.SMELTD_API_URL ?? "http://127.0.0.1:8080").replace(/\/+$/, "");

const nextConfig: NextConfig = {
  // Static SPA export (`frontend/out/`) embedded into the single `smeltd` binary.
  output: isExport ? "export" : undefined,
  images: { unoptimized: true },
  ...(isExport
    ? {}
    : {
        async rewrites() {
          return [
            {
              source: "/api/v1/:path*",
              destination: `${devBackend}/api/v1/:path*`,
            },
          ];
        },
      }),
  turbopack: {
    rules: {
      "*.css": {
        loaders: ["@tailwindcss/turbopack"],
        as: "*.css",
      },
    },
  },
};

export default nextConfig;
