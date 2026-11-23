/**
 * Test helpers for anything that talks to the API through TanStack Query:
 * a fresh client per test and a render wrapper with the providers Studio
 * mounts (query client, tooltips, toast host).
 */
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render } from "@testing-library/react";
import type { ReactNode } from "react";

import { Toaster } from "@/components/ui/sonner";
import { TooltipProvider } from "@/components/ui/tooltip";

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
