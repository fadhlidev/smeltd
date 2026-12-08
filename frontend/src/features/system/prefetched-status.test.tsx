import { render, screen } from "@testing-library/react";
import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { Providers } from "@/app/providers";
import { PrefetchedBackendStatus } from "@/features/system/prefetched-status";
import { API, server, startMswServer } from "@/test/msw";

startMswServer();

describe("PrefetchedBackendStatus", () => {
  it("fetches and renders the live backend status on the client", async () => {
    server.use(http.get(`${API}/version`, () => HttpResponse.json({ name: "smeltd", version: "9.9.9" })));
    render(
      <Providers>
        <PrefetchedBackendStatus />
      </Providers>,
    );
    expect(await screen.findByText("smeltd 9.9.9")).toBeInTheDocument();
  });
});
