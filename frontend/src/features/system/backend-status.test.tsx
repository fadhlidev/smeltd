import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { BackendStatusBadge, backendStatusQuery } from "@/features/system";
import { http } from "@/lib/smeltd/http";
import { makeQueryClient } from "@/lib/smeltd/query-client";

/** Renders the badge inside a fresh query client, optionally seeded with a status. */
function renderBadge(seed?: unknown) {
  const client = makeQueryClient();
  if (seed) client.setQueryData(backendStatusQuery.queryKey, seed as never);
  return render(
    <QueryClientProvider client={client}>
      <BackendStatusBadge />
    </QueryClientProvider>,
  );
}

describe("BackendStatusBadge", () => {
  it("shows the prefetched status right away", () => {
    vi.spyOn(http, "get").mockReturnValue(new Promise(() => {}));
    renderBadge({ ok: true, name: "smeltd", version: "9.9.9" });
    expect(screen.getByRole("status")).toHaveTextContent("smeltd 9.9.9");
  });

  it("shows Connecting until the first answer, then the status", async () => {
    vi.spyOn(http, "get").mockResolvedValue({ data: { name: "smeltd", version: "0.2.0" } });
    renderBadge();
    expect(screen.getByRole("status")).toHaveTextContent("Connecting…");
    expect(await screen.findByText("smeltd 0.2.0")).toBeInTheDocument();
  });
});
