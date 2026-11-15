import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("next/server", () => ({ connection: vi.fn(async () => undefined) }));
vi.mock("@/lib/smeltd/server", () => ({
  getBackendStatus: vi.fn(async () => ({ ok: true, name: "smeltd", version: "9.9.9" })),
}));

import { BackendStatusBadge } from "@/components/backend-status";

describe("BackendStatusBadge", () => {
  it("loads the status and renders the view", async () => {
    render(await BackendStatusBadge());
    expect(screen.getByRole("status")).toHaveTextContent("smeltd 9.9.9");
  });
});
