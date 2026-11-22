import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render } from "@testing-library/react";
import { HttpResponse, http } from "msw";
import type { ReactNode } from "react";

import { Toaster } from "@/components/ui/sonner";
import { TooltipProvider } from "@/components/ui/tooltip";
import { API, server } from "@/test/msw";

import type { FileEntry } from "./tree";

/** A query client for one test: no retries, so errors show at once. */
export function testClient() {
  return new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
}

/** Renders `ui` with a fresh query client, tooltips and the toast host. */
export function renderWithQuery(ui: ReactNode, client = testClient()) {
  return {
    client,
    ...render(
      <QueryClientProvider client={client}>
        <TooltipProvider>{ui}</TooltipProvider>
        <Toaster />
      </QueryClientProvider>,
    ),
  };
}

/** A sample project tree as `GET /files` lists it. */
export const PROJECT: FileEntry[] = [
  { path: "pipelines", kind: "folder" },
  { path: "pipelines/daily.pipeline.yaml", kind: "file", size: 12 },
  { path: "smeltd.yaml", kind: "file", size: 20 },
];

/** Answers `GET /files` with `entries`. */
export function serveTree(entries: FileEntry[] = PROJECT) {
  server.use(http.get(`${API}/files`, () => HttpResponse.json({ files: entries })));
}

/** An error answer in the backend's envelope. */
export function apiError(status: number, message: string) {
  return HttpResponse.json({ error: { code: "x", message } }, { status });
}
