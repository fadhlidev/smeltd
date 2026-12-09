import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("@/features/shell", () => ({
  SectionPage: ({ href, empty }: { href: string; empty: string }) => (
    <p>
      {href}:{empty}
    </p>
  ),
  PageHeader: ({ title }: { title: string }) => <h1>{title}</h1>,
}));
vi.mock("@/features/schedules", () => ({ SchedulesPage: () => <p>schedules</p> }));
vi.mock("@/features/notifications", () => ({ NotificationsPage: () => <p>notifications</p> }));
vi.mock("@/features/connections", () => ({ ConnectionsPage: () => <p>connections</p> }));
vi.mock("@/features/settings", () => ({ SettingsPage: () => <p>settings</p> }));
vi.mock("@/features/run-history", () => ({ RunsPage: () => <p>runs</p> }));
vi.mock("@/features/ops", () => ({ OpsPage: () => <p>ops</p> }));
vi.mock("@/features/plugins", () => ({ PluginsPage: () => <p>plugins</p> }));
vi.mock("@/features/quality", () => ({ QualityPage: () => <p>quality</p> }));
vi.mock("@/features/explorer", () => ({ ProjectWorkspace: () => <p>workspace</p> }));

import ConnectionsPage from "@/app/(studio)/connections/page";
import NotificationsPage from "@/app/(studio)/notifications/page";
import OpsRoutePage from "@/app/(studio)/ops/page";
import PluginsRoutePage from "@/app/(studio)/plugins/page";
import ProjectsPage from "@/app/(studio)/projects/page";
import QualityRoutePage from "@/app/(studio)/quality/page";
import RunsPage from "@/app/(studio)/runs/page";
import SchedulesPage from "@/app/(studio)/schedules/page";
import SettingsPage from "@/app/(studio)/settings/page";

describe("Studio area pages", () => {
  it.each([
    [RunsPage, "runs"],
    [OpsRoutePage, "ops"],
    [QualityRoutePage, "quality"],
    [PluginsRoutePage, "plugins"],
    [SchedulesPage, "schedules"],
    [NotificationsPage, "notifications"],
    [ConnectionsPage, "connections"],
    [SettingsPage, "settings"],
  ])("renders its section", (Page, text) => {
    render(<Page />);
    expect(screen.getByText(text)).toBeInTheDocument();
  });
});


describe("Projects page", () => {
  it("shows the project workspace under its title", () => {
    render(<ProjectsPage />);
    expect(screen.getByRole("heading", { name: "Projects" })).toBeInTheDocument();
    expect(screen.getByText("workspace")).toBeInTheDocument();
  });
});
