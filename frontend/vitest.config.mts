import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

/**
 * Unit/component test config. `@/` paths resolve via Vite's native tsconfig support.
 * `server-only` is stubbed because it throws outside the React Server bundler.
 */
export default defineConfig({
  plugins: [react()],
  resolve: {
    tsconfigPaths: true,
    alias: { "server-only": new URL("./src/test/server-only-stub.ts", import.meta.url).pathname },
  },
  test: {
    environment: "jsdom",
    setupFiles: ["./src/test/setup.ts"],
    include: ["src/**/*.test.{ts,tsx}"],
    restoreMocks: true,
    unstubEnvs: true,
    unstubGlobals: true,
    // Generous on purpose: on a loaded machine (the full gate builds Rust in
    // parallel) slow renders, not bugs, used to trip the 5 s default.
    testTimeout: 30_000,
    coverage: {
      provider: "v8",
      include: ["src/**/*.{ts,tsx}"],
      // shadcn-generated code (components/ui, hooks) is vendored, not ours to test.
      exclude: [
        "src/**/*.test.{ts,tsx}",
        "src/**/test-utils.tsx",
        "src/test/**",
        "src/app/layout.tsx",
        "src/components/ui/**",
        "src/hooks/use-mobile.ts",
      ],
      thresholds: { lines: 80, branches: 80, functions: 80, statements: 80 },
    },
  },
});
