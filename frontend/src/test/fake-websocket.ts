/**
 * A stand-in for the browser's `WebSocket` in unit tests: records every
 * socket opened, and lets the test play the server (open it, send
 * messages, close it). jsdom has no server to connect to, and MSW's
 * socket interception doesn't deliver messages under jsdom's events.
 */
import { vi } from "vitest";

/** One socket the code under test opened. */
export class FakeWebSocket {
  /** Every socket opened since {@link installFakeWebSocket}, oldest first. */
  static opened: FakeWebSocket[] = [];
  onopen: ((e: Event) => void) | null = null;
  onmessage: ((e: MessageEvent) => void) | null = null;
  onclose: ((e: CloseEvent) => void) | null = null;
  onerror: ((e: Event) => void) | null = null;
  /** Whether the code closed it. */
  closed = false;

  /** Records the socket to `url`. */
  constructor(readonly url: string) {
    FakeWebSocket.opened.push(this);
  }

  /** The code closes the socket. */
  close() {
    this.closed = true;
  }

  /** The server accepts the connection. */
  open() {
    this.onopen?.(new Event("open"));
  }

  /** The server sends `data`. */
  receive(data: unknown) {
    this.onmessage?.(new MessageEvent("message", { data }));
  }

  /** The server closes the connection. */
  end() {
    this.onclose?.(new CloseEvent("close", { code: 1000 }));
  }
}

/** Replaces `WebSocket` with {@link FakeWebSocket} for this test (Vitest restores globals after it). */
export function installFakeWebSocket() {
  FakeWebSocket.opened = [];
  vi.stubGlobal("WebSocket", FakeWebSocket);
}
