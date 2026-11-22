import { fireEvent, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

const theme = vi.hoisted(() => ({ theme: "system", resolvedTheme: "dark", setTheme: vi.fn() }));
vi.mock("next-themes", () => ({ useTheme: () => theme }));
vi.mock("next/navigation", () => ({ useRouter: () => ({ push: vi.fn() }), usePathname: () => "/projects" }));

import { SidebarProvider } from "@/components/ui/sidebar";
import { TooltipProvider } from "@/components/ui/tooltip";
import { ThemeMenu, usePaletteStore } from "@/features/shell";

import { PaletteButton } from "./palette-button";
import { renderWithUi } from "./test-utils";

beforeEach(() => {
  theme.theme = "system";
  theme.resolvedTheme = "dark";
  theme.setTheme.mockReset();
  usePaletteStore.setState({ open: false });
});

/** Renders `ui` inside the sidebar context its menu buttons need. */
function renderInSidebar(ui: React.ReactNode) {
  return renderWithUi(<SidebarProvider>{ui}</SidebarProvider>);
}

/** Opens the theme menu from the keyboard (Radix ignores synthetic clicks). */
function openMenu() {
  fireEvent.keyDown(screen.getByRole("button", { name: "Theme" }), { key: "Enter" });
}

describe("ThemeMenu", () => {
  it("checks the current choice", () => {
    renderInSidebar(<ThemeMenu />);
    openMenu();
    expect(screen.getByRole("menuitemradio", { name: "System" })).toHaveAttribute("aria-checked", "true");
    expect(screen.getByRole("menuitemradio", { name: "Dark" })).toHaveAttribute("aria-checked", "false");
  });

  it("sets the chosen theme", () => {
    renderInSidebar(<ThemeMenu />);
    openMenu();
    fireEvent.click(screen.getByRole("menuitemradio", { name: "Light" }));
    expect(theme.setTheme).toHaveBeenCalledWith("light");
  });

  it("shows a sun in light mode and a moon otherwise", () => {
    theme.resolvedTheme = "light";
    const { container, rerender } = renderInSidebar(<ThemeMenu />);
    expect(container.querySelector(".lucide-sun")).not.toBeNull();
    theme.resolvedTheme = "dark";
    rerender(
      <TooltipProvider>
        <SidebarProvider>
          <ThemeMenu />
        </SidebarProvider>
      </TooltipProvider>,
    );
    expect(container.querySelector(".lucide-moon")).not.toBeNull();
  });
});

describe("PaletteButton", () => {
  it("opens the palette", () => {
    renderInSidebar(<PaletteButton />);
    fireEvent.click(screen.getByRole("button", { name: "Search" }));
    expect(usePaletteStore.getState().open).toBe(true);
  });
});
