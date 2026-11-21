import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("@/features/shell", () => ({
  StudioShell: ({ sidebarFooter, children }: { sidebarFooter: React.ReactNode; children: React.ReactNode }) => (
    <div>
      <aside>{sidebarFooter}</aside>
      <main>{children}</main>
    </div>
  ),
}));
vi.mock("@/features/system/prefetched-status", () => ({
  PrefetchedBackendStatus: () => <span>status</span>,
}));

import StudioLayout from "@/app/(studio)/layout";

describe("StudioLayout", () => {
  it("puts the engine status in the sidebar footer and the page in the shell", () => {
    render(<StudioLayout params={Promise.resolve({})}>{<p>page</p>}</StudioLayout>);
    expect(screen.getByText("status")).toBeInTheDocument();
    expect(screen.getByText("page")).toBeInTheDocument();
  });
});
