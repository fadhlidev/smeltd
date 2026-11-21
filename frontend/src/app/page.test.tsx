import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("next/server", () => ({ connection: vi.fn(async () => undefined) }));
vi.mock("@/lib/smeltd/server", () => ({
  getBackendStatus: vi.fn(async () => ({ ok: true, name: "smeltd", version: "9.9.9" })),
}));

import Home, { PrefetchedBackendStatus } from "@/app/page";
import { Providers } from "@/app/providers";
import { http } from "@/lib/smeltd/http";

describe("Home", () => {
  it("renders the title and a status placeholder", () => {
    render(<Home />);
    expect(screen.getByRole("heading", { level: 1, name: "Smeltd Studio" })).toBeInTheDocument();
    expect(screen.getByRole("status")).toBeInTheDocument();
  });
});

describe("PrefetchedBackendStatus", () => {
  it("shows the server-prefetched status without a browser request", async () => {
    const get = vi.spyOn(http, "get").mockReturnValue(new Promise(() => {}));
    render(<Providers>{await PrefetchedBackendStatus()}</Providers>);
    expect(screen.getByRole("status")).toHaveTextContent("smeltd 9.9.9");
    expect(get).not.toHaveBeenCalled();
  });
});
