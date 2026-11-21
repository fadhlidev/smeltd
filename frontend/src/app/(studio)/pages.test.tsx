import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("@/features/shell", () => ({
  SectionPage: ({ href, empty }: { href: string; empty: string }) => (
    <p>
      {href}:{empty}
    </p>
  ),
}));

import ConnectionsPage from "@/app/(studio)/connections/page";
import ProjectsPage from "@/app/(studio)/projects/page";
import RunsPage from "@/app/(studio)/runs/page";
import SchedulesPage from "@/app/(studio)/schedules/page";
import SettingsPage from "@/app/(studio)/settings/page";

describe("Studio area pages", () => {
  it.each([
    [ProjectsPage, "/projects:No projects"],
    [RunsPage, "/runs:No runs"],
    [SchedulesPage, "/schedules:No schedules"],
    [ConnectionsPage, "/connections:No connections"],
    [SettingsPage, "/settings:Nothing to set yet"],
  ])("renders its section", (Page, text) => {
    render(<Page />);
    expect(screen.getByText(text)).toBeInTheDocument();
  });
});
