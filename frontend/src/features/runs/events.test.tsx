import { act, renderHook, waitFor } from "@testing-library/react";
import { QueryClientProvider } from "@tanstack/react-query";
import { HttpResponse, http } from "msw";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it } from "vitest";

import { smeltdKeys } from "@/lib/smeltd/query-keys";
import { FakeWebSocket, installFakeWebSocket } from "@/test/fake-websocket";
import { API, server, startMswServer } from "@/test/msw";
import { testClient } from "@/test/query";

import { eventsUrl, useLiveRun, useRunEvents } from "./events";

startMswServer();
beforeEach(() => {
  installFakeWebSocket();
  // Sign-in off by default: the socket needs no ticket.
  server.use(http.post(`${API}/auth/ticket`, () => HttpResponse.json({ error: { code: "auth_off" } }, { status: 409 })));
});

/** Studio's config pointing the browser at `url`. */
const config = (url: string | null) => http.get("/api/config", () => HttpResponse.json({ public_api_url: url }));

/** `useRunEvents` and `useLiveRun` of `id` together, with a fresh client. */
function follow(id: string | undefined) {
  const client = testClient();
  const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
  const hook = renderHook(({ run }) => ({ state: useRunEvents(run), live: useLiveRun(run) }), {
    wrapper,
    initialProps: { run: id },
  });
  return { client, ...hook };
}

/** The socket the hook opened, once it has. */
async function opened(n = 1): Promise<FakeWebSocket> {
  await waitFor(() => expect(FakeWebSocket.opened).toHaveLength(n));
  return FakeWebSocket.opened[n - 1];
}

describe("eventsUrl", () => {
  it("turns the API base into the run's socket URL", () => {
    expect(eventsUrl("http://h:8080/", "r 1")).toBe("ws://h:8080/api/v1/runs/r%201/events");
    expect(eventsUrl("https://h", "r")).toBe("wss://h/api/v1/runs/r/events");
    expect(eventsUrl("/smeltd", "r", "https://studio.test")).toBe("wss://studio.test/smeltd/api/v1/runs/r/events");
    expect(eventsUrl("http://h", "r", undefined, "t+1")).toBe("ws://h/api/v1/runs/r/events?ticket=t%2B1");
    expect(eventsUrl("http://h", "r", undefined, null)).toBe("ws://h/api/v1/runs/r/events");
  });
});

describe("useRunEvents", () => {
  it("folds the events into the live run and stores done as the run detail", async () => {
    server.use(config("http://smeltd.test:8080"));
    const { result, client } = follow("r1");
    const socket = await opened();
    expect(socket.url).toBe("ws://smeltd.test:8080/api/v1/runs/r1/events");
    act(() => {
      socket.open();
      socket.receive('{"type":"step_started","id":"gen"}');
      socket.receive('{"type":"metrics","nodes":[{"id":"gen","records_in":0,"records_out":7,"records_error":0,"records_per_sec":7}]}');
      socket.receive("garbage");
    });
    expect(result.current.state).toBe("open");
    expect(result.current.live.steps.gen?.records_out).toBe(7);
    act(() => {
      socket.receive('{"type":"done","run_id":"r1","status":"succeeded","name":"p","kind":"pipeline","started_at":"t","steps":[]}');
      socket.end();
    });
    expect(client.getQueryData(smeltdKeys.run("r1"))).toEqual({
      run_id: "r1",
      status: "succeeded",
      name: "p",
      kind: "pipeline",
      started_at: "t",
      steps: [],
    });
    expect(result.current.state).toBe("closed");
  });

  it("marks the run detail paused and running again", async () => {
    server.use(config("http://smeltd.test:8080"));
    const { client } = follow("r1");
    const socket = await opened();
    const run = { run_id: "r1", status: "running", name: "p", kind: "pipeline", started_at: "t", steps: [] };
    client.setQueryData(smeltdKeys.run("r1"), run);
    act(() => {
      socket.open();
      socket.receive('{"type":"paused","step":"gen","matched":1,"columns":[],"records":[{"a":1}]}');
    });
    expect(client.getQueryData(smeltdKeys.run("r1"))).toMatchObject({ status: "paused", paused: { step: "gen", records: [{ a: 1 }] } });
    act(() => socket.receive('{"type":"resumed"}'));
    expect(client.getQueryData(smeltdKeys.run("r1"))).toEqual(run);
  });

  it("ignores a pause before the run detail is known", async () => {
    server.use(config("http://smeltd.test:8080"));
    const { client } = follow("r1");
    const socket = await opened();
    act(() => socket.receive('{"type":"paused","step":"gen","matched":1,"columns":[],"records":[]}'));
    expect(client.getQueryData(smeltdKeys.run("r1"))).toBeUndefined();
  });

  it("closes the socket when the run changes or the view goes, and opens one for the new run", async () => {
    server.use(config("http://smeltd.test:8080"));
    const { result, rerender, unmount } = follow("r1");
    const first = await opened();
    act(() => first.open());
    rerender({ run: "r2" });
    const second = await opened(2);
    expect(first.closed).toBe(true);
    expect(second.url).toContain("/runs/r2/events");
    expect(result.current.state).toBe("off");
    unmount();
    expect(second.closed).toBe(true);
  });

  it("signs the socket in with a ticket", async () => {
    server.use(
      config("http://smeltd.test:8080"),
      http.post(`${API}/auth/ticket`, () => HttpResponse.json({ ticket: "smeltd-ticket_abc" })),
    );
    follow("r1");
    expect((await opened()).url).toBe("ws://smeltd.test:8080/api/v1/runs/r1/events?ticket=smeltd-ticket_abc");
  });

  it("falls back to polling when no ticket can be had", async () => {
    server.use(
      config("http://smeltd.test:8080"),
      http.post(`${API}/auth/ticket`, () => HttpResponse.json({ error: { code: "forbidden" } }, { status: 403 })),
    );
    const { result } = follow("r1");
    await waitFor(() => expect(result.current.state).toBe("closed"));
    expect(FakeWebSocket.opened).toHaveLength(0);
  });

  it("opens nothing when the view goes before the ticket comes", async () => {
    let answer!: () => void;
    const gate = new Promise<void>((resolve) => (answer = resolve));
    server.use(
      config("http://smeltd.test:8080"),
      http.post(`${API}/auth/ticket`, async () => {
        await gate;
        return HttpResponse.json({ ticket: "t" });
      }),
    );
    const { client, unmount } = follow("r1");
    await waitFor(() => expect(client.getQueryData(smeltdKeys.runLive("r1"))).toBeDefined());
    unmount();
    answer();
    await new Promise((r) => setTimeout(r, 50));
    expect(FakeWebSocket.opened).toHaveLength(0);
  });

  it("stays off without a run or a public URL", async () => {
    server.use(config(null));
    const { result, client } = follow("r1");
    await waitFor(() => expect(client.getQueryData(smeltdKeys.config())).toEqual({ public_api_url: null }));
    expect(result.current.state).toBe("off");
    expect(FakeWebSocket.opened).toHaveLength(0);
    expect(follow(undefined).result.current).toEqual({ state: "off", live: { steps: {}, logs: [], missed: 0 } });
  });
});
