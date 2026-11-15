import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { BackendStatusView } from "@/components/backend-status-view";

describe("BackendStatusView", () => {
  it("shows name and version when connected", () => {
    render(<BackendStatusView status={{ ok: true, name: "smeltd", version: "0.1.0" }} />);
    expect(screen.getByRole("status")).toHaveTextContent("smeltd 0.1.0");
  });

  it("shows a short offline label and keeps the reason in the tooltip", () => {
    render(<BackendStatusView status={{ ok: false, error: "HTTP 503" }} />);
    const badge = screen.getByRole("status");
    expect(badge).toHaveTextContent(/^Engine offline$/);
    expect(badge).toHaveAttribute("title", "HTTP 503");
  });
});
