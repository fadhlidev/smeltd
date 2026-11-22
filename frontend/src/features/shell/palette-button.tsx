"use client";

import { Search } from "lucide-react";

import { SidebarMenuButton } from "@/components/ui/sidebar";

import { usePaletteStore } from "./palette-store";

/** Sidebar entry that opens the command palette, showing its shortcut. */
export function PaletteButton() {
  const setOpen = usePaletteStore((s) => s.setOpen);
  return (
    <SidebarMenuButton tooltip="Search (⌘K)" aria-label="Search" onClick={() => setOpen(true)}>
      <Search />
      <span>Search</span>
      <kbd className="ml-auto rounded border bg-muted px-1.5 font-mono text-xs text-muted-foreground">⌘K</kbd>
    </SidebarMenuButton>
  );
}
