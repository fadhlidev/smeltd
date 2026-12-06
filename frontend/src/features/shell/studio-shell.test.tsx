import { fireEvent, screen, within } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

const pathname = vi.hoisted(() => ({ value: "/runs/7" }));
vi.mock("next/navigation", () => ({ usePathname: () => pathname.value, useRouter: () => ({ push: vi.fn() }) }));

import { PageHeader, StudioShell } from "@/features/shell";

import { renderWithUi } from "./test-utils";

beforeEach(() => {
  pathname.value = "/runs/7";
});

describe("StudioShell", () => {
  it("shows every area, marks the current one, and renders the page", () => {
    renderWithUi(
      <StudioShell sidebarFooter={<span>engine ok</span>}>
        <p>page body</p>
      </StudioShell>,
    );
    for (const label of ["Projects", "Runs", "Ops", "Quality", "Schedules", "Connections", "Plugins", "Settings"]) {
      expect(screen.getByRole("link", { name: label })).toBeInTheDocument();
    }
    expect(screen.getByRole("link", { name: "Runs" })).toHaveAttribute("data-active", "true");
    expect(screen.getByRole("link", { name: "Projects" })).toHaveAttribute("data-active", "false");
    expect(screen.getByRole("link", { name: "Runs" })).toHaveAttribute("href", "/runs");
    expect(screen.getByText("engine ok")).toBeInTheDocument();
    expect(screen.getByText("page body")).toBeInTheDocument();
  });

  it("offers search and the theme menu in the sidebar", () => {
    renderWithUi(
      <StudioShell>
        <p>page body</p>
      </StudioShell>,
    );
    expect(screen.getByRole("button", { name: "Search" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Theme" })).toBeInTheDocument();
  });

  it("links the brand symbol and product name home", () => {
    renderWithUi(
      <StudioShell>
        <p>page body</p>
      </StudioShell>,
    );
    const home = screen.getByRole("link", { name: "smeltd Studio" });
    expect(home).toHaveAttribute("href", "/projects");
    expect(home.querySelectorAll("img")).toHaveLength(2);
  });

  it("keeps only the theme menu in the footer when no footer is given", () => {
    const { container } = renderWithUi(
      <StudioShell>
        <p>page body</p>
      </StudioShell>,
    );
    const footer = container.querySelector('[data-sidebar="footer"]');
    expect(footer?.textContent).toBe("Theme");
  });
});

describe("PageHeader", () => {
  it("shows the title and the primary action, and toggles the sidebar", () => {
    renderWithUi(
      <StudioShell>
        <PageHeader title="Runs" action={<button>Run</button>} />
      </StudioShell>,
    );
    const header = screen.getByRole("banner");
    expect(within(header).getByRole("heading", { name: "Runs" })).toBeInTheDocument();
    expect(within(header).getByRole("button", { name: "Run" })).toBeInTheDocument();
    const toggle = within(header).getByRole("button", { name: "Toggle sidebar" });
    const sidebar = document.querySelector('[data-slot="sidebar"][data-state]');
    expect(sidebar).toHaveAttribute("data-state", "expanded");
    fireEvent.click(toggle);
    expect(sidebar).toHaveAttribute("data-state", "collapsed");
  });

  it("has no action slot when there is no action", () => {
    renderWithUi(
      <StudioShell>
        <PageHeader title="Settings" />
      </StudioShell>,
    );
    expect(within(screen.getByRole("banner")).getAllByRole("button")).toHaveLength(1);
  });
});
