/**
 * Global test setup: adds jest-dom matchers (`toBeInTheDocument`, …) to Vitest's
 * `expect`, and unmounts rendered trees after each test (Vitest globals are off, so
 * Testing Library can't register its own auto-cleanup). Also gives jsdom the
 * `matchMedia` it lacks (next-themes and shadcn's sidebar read it), always
 * answering "no match" (desktop width, no OS dark-mode preference).
 */
import "@testing-library/jest-dom/vitest";

import { cleanup } from "@testing-library/react";
import { afterEach } from "vitest";

afterEach(cleanup);

Object.defineProperty(window, "matchMedia", {
  writable: true,
  value: (query: string): MediaQueryList =>
    ({
      matches: false,
      media: query,
      onchange: null,
      addEventListener: () => {},
      removeEventListener: () => {},
      addListener: () => {},
      removeListener: () => {},
      dispatchEvent: () => false,
    }) as MediaQueryList,
});
