/**
 * MSW server for tests that talk to the smeltd API: requests to the Studio
 * proxy (`/api/smeltd/...`) are answered by handlers at the HTTP layer, so the
 * real axios instance, headers and parsing are exercised. Call
 * {@link startMswServer} once per test file; it fails any request no handler
 * answers, so a test can't silently depend on an unmocked call.
 */
import { setupServer } from "msw/node";
import { afterAll, afterEach, beforeAll } from "vitest";

/** URL prefix the axios instance sends to, resolved against jsdom's location. */
export const API = "/api/smeltd";

/** The shared server; add per-test answers with `server.use(...)`. */
export const server = setupServer();

/** Starts the server for this file, resets handlers after each test, stops it at the end. */
export function startMswServer() {
  beforeAll(() => server.listen({ onUnhandledRequest: "error" }));
  afterEach(() => server.resetHandlers());
  afterAll(() => server.close());
}
