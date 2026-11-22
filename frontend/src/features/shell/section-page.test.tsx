import { screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/schedules", useRouter: () => ({ push: () => {} }) }));

import { SectionPage, StudioShell } from "@/features/shell";

import { renderWithUi } from "./test-utils";

describe("SectionPage", () => {
  it("shows the area title and its empty state", () => {
    renderWithUi(
      <StudioShell>
        <SectionPage href="/schedules" empty="No schedules" />
      </StudioShell>,
    );
    expect(screen.getByRole("heading", { level: 1, name: "Schedules" })).toBeInTheDocument();
    expect(screen.getByText("No schedules")).toBeInTheDocument();
  });

  it("rejects an area that is not in the sidebar", () => {
    expect(() => SectionPage({ href: "/nope", empty: "x" })).toThrow("unknown section /nope");
  });
});
