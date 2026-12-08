"use client";

/**
 * Follows a run over its events socket (`WS /api/v1/runs/{id}/events`) on the
 * same origin as Studio (or `NEXT_PUBLIC_API_ORIGIN` during local dev). Events
 * go into the query cache: the folded {@link LiveRun} under `runLive(id)`,
 * `done` as the run detail, and `paused`/`resumed` as its status.
 * Once the socket closes or fails, the run detail falls back to polling.
 */
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";

import { eventsTicket } from "@/features/auth";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { applyEvent, type DoneDetail, EMPTY_LIVE, type LiveRun, parseEvent, payload, withPause } from "./live";

/**
 * Resolves the HTTP origin used for WebSocket connections. In single-binary
 * production mode this is `window.location.origin` (same origin as `smeltd`).
 */
export function eventsOrigin(): string | null {
  const envOrigin = process.env.NEXT_PUBLIC_API_ORIGIN?.trim();
  if (envOrigin) return envOrigin;
  if (typeof window === "undefined") return null;
  return window.location.origin;
}

/**
 * The events socket URL of run `id` under `base` (`http(s)://host[:port]`,
 * or a path on this origin): the scheme becomes `ws(s)`. A sign-in
 * `ticket` goes in the query (a browser socket can't send headers).
 */
export function eventsUrl(base: string, id: string, origin = window.location.origin, ticket?: string | null): string {
  const url = new URL(`${base.replace(/\/+$/, "")}/api/v1/runs/${encodeURIComponent(id)}/events`, origin);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  if (ticket) url.searchParams.set("ticket", ticket);
  return url.toString();
}

/** How the socket of a run is doing. */
export type SocketState = "off" | "open" | "closed";

/**
 * Keeps run `id`'s events socket open until `done` (or `id` changes) and
 * feeds the cache. The socket is signed in with a one-use ticket (none
 * while sign-in is off). Returns `"open"` while events flow, else `"off"`
 * (no run or no WebSocket support) or `"closed"` (ended, failed, or no ticket):
 * then poll.
 */
export function useRunEvents(id: string | undefined): SocketState {
  const client = useQueryClient();
  const base = eventsOrigin();
  const [state, setState] = useState<{ id: string; state: SocketState } | null>(null);

  useEffect(() => {
    if (id === undefined || base === null || typeof WebSocket === "undefined") return;
    const key = smeltdKeys.runLive(id);
    client.setQueryData<LiveRun>(key, EMPTY_LIVE);
    const abort = new AbortController();
    let socket: WebSocket | undefined;

    /** Opens the socket with `ticket` and feeds its events into the cache. */
    const connect = (ticket: string | null) => {
      if (abort.signal.aborted) return;
      socket = new WebSocket(eventsUrl(base, id, undefined, ticket));
      socket.onopen = () => setState({ id, state: "open" });
      socket.onmessage = (msg: MessageEvent) => {
        const event = parseEvent(msg.data);
        if (!event) return;
        if (event.type === "done") {
          client.setQueryData(smeltdKeys.run(id), payload(event));
          return;
        }
        if (event.type === "paused" || event.type === "resumed") {
          const pause = event.type === "paused" ? payload(event) : null;
          client.setQueryData<DoneDetail>(smeltdKeys.run(id), (run) => run && withPause(run, pause));
          return;
        }
        client.setQueryData<LiveRun>(key, (live) => applyEvent(live ?? EMPTY_LIVE, event));
      };
      socket.onclose = () => setState({ id, state: "closed" });
    };

    eventsTicket(abort.signal).then(connect, () => {
      // No ticket, no socket: the run view polls instead.
      if (!abort.signal.aborted) setState({ id, state: "closed" });
    });
    return () => {
      abort.abort();
      if (socket) {
        socket.onclose = null;
        socket.close();
      }
    };
  }, [client, id, base]);

  if (id === undefined || base === null) return "off";
  return state?.id === id ? state.state : "off";
}

/** What run `id`'s events told so far (empty without a run or a socket). */
export function useLiveRun(id: string | undefined): LiveRun {
  const { data } = useQuery({
    queryKey: smeltdKeys.runLive(id ?? ""),
    // Written by the socket only: never fetched, never stale.
    queryFn: () => EMPTY_LIVE,
    enabled: false,
    staleTime: Infinity,
  });
  return id === undefined ? EMPTY_LIVE : (data ?? EMPTY_LIVE);
}
