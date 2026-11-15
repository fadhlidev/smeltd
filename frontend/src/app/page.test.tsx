import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("@/components/backend-status", () => ({
  BackendStatusBadge: () => <span role="status">smeltd 0.1.0</span>,
}));

import Home from "@/app/page";

describe("Home", () => {
  it("renders the title and the engine status", () => {
    render(<Home />);
    expect(screen.getByRole("heading", { level: 1, name: "Smeltd Studio" })).toBeInTheDocument();
    expect(screen.getByRole("status")).toBeInTheDocument();
  });
});
