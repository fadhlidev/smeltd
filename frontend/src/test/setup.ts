/**
 * Global test setup: adds jest-dom matchers (`toBeInTheDocument`, …) to Vitest's
 * `expect`, and unmounts rendered trees after each test (Vitest globals are off, so
 * Testing Library can't register its own auto-cleanup). Also gives jsdom the
 * `matchMedia` it lacks (next-themes and shadcn's sidebar read it), always
 * answering "no match" (desktop width, no OS dark-mode preference). Also stubs
 * `ResizeObserver` and `Element.scrollIntoView`, which cmdk (the command
 * palette) calls and jsdom doesn't implement; layout never happens in jsdom, so
 * doing nothing is the faithful answer. Async queries wait up to 5 s (see
 * `configure` below) so a busy machine doesn't fail a correct test.
 * jsdom's `Blob` has no `stream()`, which Node's fetch reads file parts of
 * a multipart form with (uploads would hang); it is added from `arrayBuffer()`.
 */
import "@testing-library/jest-dom/vitest";

import { cleanup, configure } from "@testing-library/react";
import { afterEach } from "vitest";

afterEach(cleanup);

// `findBy*` / `waitFor` give up after 1 s by default; a loaded machine can be
// slower than that without anything being wrong.
configure({ asyncUtilTimeout: 5_000 });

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

/** Layout-free `ResizeObserver`: jsdom never resizes anything, so it never fires. */
class NoopResizeObserver {
  /** Starts watching an element; nothing to do without layout. */
  observe() {}
  /** Stops watching an element. */
  unobserve() {}
  /** Stops watching everything. */
  disconnect() {}
}
globalThis.ResizeObserver ??= NoopResizeObserver;
Element.prototype.scrollIntoView ??= () => {};

// jsdom does no layout; the code editor measures text ranges, so give them empty boxes.
Range.prototype.getClientRects ??= () => ({ length: 0, item: () => null, [Symbol.iterator]: [][Symbol.iterator] }) as unknown as DOMRectList;
Range.prototype.getBoundingClientRect ??= () => new DOMRect();

// Node's fetch reads `FormData` file parts with `stream()`, which jsdom's Blob lacks.
/** The blob's whole content as a one-chunk stream. */
function blobStream(this: Blob): ReadableStream<Uint8Array<ArrayBuffer>> {
  /** Reads the blob's bytes. */
  const read = () => this.arrayBuffer();
  return new ReadableStream<Uint8Array<ArrayBuffer>>({
    /** Hands over the whole content as one chunk. */
    async start(controller) {
      controller.enqueue(new Uint8Array(await read()));
      controller.close();
    },
  });
}
Blob.prototype.stream ??= blobStream;
