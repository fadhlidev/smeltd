import { act, fireEvent, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

const push = vi.hoisted(() => vi.fn());
const setTheme = vi.hoisted(() => vi.fn());
vi.mock("next/navigation", () => ({ useRouter: () => ({ push }), usePathname: () => "/projects" }));
vi.mock("next-themes", () => ({ useTheme: () => ({ setTheme, theme: "dark", resolvedTheme: "dark" }) }));

import { CommandPalette, usePaletteStore } from "@/features/shell";

import { renderWithUi } from "./test-utils";

beforeEach(() => {
  usePaletteStore.setState({ open: false });
  push.mockReset();
  setTheme.mockReset();
});

/** Presses Ctrl+K on the document, the palette's hotkey off macOS. */
function pressModK(target: Element | Document = document) {
  fireEvent.keyDown(target, { key: "k", code: "KeyK", ctrlKey: true });
  fireEvent.keyUp(target, { key: "k", code: "KeyK", ctrlKey: true });
}

describe("CommandPalette", () => {
  it("is closed until asked for", () => {
    renderWithUi(<CommandPalette />);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("opens with Ctrl+K and closes with it again", () => {
    renderWithUi(<CommandPalette />);
    act(() => pressModK());
    expect(screen.getByRole("dialog", { name: "Commands" })).toBeInTheDocument();
    act(() => pressModK());
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("opens even while typing in a field", () => {
    renderWithUi(
      <>
        <input aria-label="name" />
        <CommandPalette />
      </>,
    );
    const field = screen.getByRole("textbox", { name: "name" });
    field.focus();
    act(() => pressModK(field));
    expect(usePaletteStore.getState().open).toBe(true);
  });

  it("lists every area and theme", () => {
    usePaletteStore.setState({ open: true });
    renderWithUi(<CommandPalette />);
    for (const name of ["Projects", "Runs", "Schedules", "Connections", "Settings", "Light", "Dark", "System"]) {
      expect(screen.getByRole("option", { name })).toBeInTheDocument();
    }
  });

  it("navigates to the chosen area and closes", () => {
    usePaletteStore.setState({ open: true });
    renderWithUi(<CommandPalette />);
    fireEvent.click(screen.getByRole("option", { name: "Runs" }));
    expect(push).toHaveBeenCalledWith("/runs");
    expect(usePaletteStore.getState().open).toBe(false);
  });

  it("switches the theme and closes", () => {
    usePaletteStore.setState({ open: true });
    renderWithUi(<CommandPalette />);
    fireEvent.click(screen.getByRole("option", { name: "Light" }));
    expect(setTheme).toHaveBeenCalledWith("light");
    expect(usePaletteStore.getState().open).toBe(false);
  });

  it("filters by what is typed and says when nothing matches", () => {
    usePaletteStore.setState({ open: true });
    renderWithUi(<CommandPalette />);
    const input = screen.getByPlaceholderText("Search");
    fireEvent.change(input, { target: { value: "sched" } });
    expect(screen.getByRole("option", { name: "Schedules" })).toBeInTheDocument();
    expect(screen.queryByRole("option", { name: "Runs" })).toBeNull();
    fireEvent.change(input, { target: { value: "zzzz" } });
    expect(screen.getByText("No match")).toBeInTheDocument();
  });
});

describe("usePaletteStore", () => {
  it("toggles and sets the open state", () => {
    const { toggle, setOpen } = usePaletteStore.getState();
    toggle();
    expect(usePaletteStore.getState().open).toBe(true);
    toggle();
    expect(usePaletteStore.getState().open).toBe(false);
    setOpen(true);
    expect(usePaletteStore.getState().open).toBe(true);
  });
});
