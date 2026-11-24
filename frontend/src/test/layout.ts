/**
 * Fake layout for tests of virtualised lists: jsdom lays nothing out, so
 * every element is 0px tall and a virtualizer shows no rows at all.
 */
import { afterEach, beforeEach, vi } from "vitest";

/**
 * Makes every element report `height` px of visible height (`clientHeight`)
 * for each test of the calling file, so a virtualised list renders the
 * rows that fit in it.
 */
export function fakeLayout(height = 300) {
  beforeEach(() => {
    vi.spyOn(HTMLElement.prototype, "clientHeight", "get").mockReturnValue(height);
    vi.spyOn(HTMLElement.prototype, "clientWidth", "get").mockReturnValue(800);
  });
  afterEach(() => {
    vi.restoreAllMocks();
  });
}
