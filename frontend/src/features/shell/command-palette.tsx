"use client";

import { useRouter } from "next/navigation";
import { useTheme } from "next-themes";
import { useHotkeys } from "react-hotkeys-hook";

import {
  Command,
  CommandDialog,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
} from "@/components/ui/command";

import { NAV_ITEMS } from "./nav";
import { usePaletteStore } from "./palette-store";
import { THEMES } from "./themes";

/** Hotkey that opens the palette: ⌘K on macOS, Ctrl+K elsewhere. */
export const PALETTE_HOTKEY = "mod+k";

/**
 * The ⌘K command palette: jump to any area or switch the theme, by typing.
 * Opens from anywhere, including while typing in a field. Choosing an item
 * runs it and closes the palette.
 */
export function CommandPalette() {
  const router = useRouter();
  const { setTheme } = useTheme();
  const { open, setOpen, toggle } = usePaletteStore();
  useHotkeys(PALETTE_HOTKEY, toggle, { preventDefault: true, enableOnFormTags: true });

  /** Runs `action`, then closes the palette. */
  const run = (action: () => void) => () => {
    action();
    setOpen(false);
  };

  return (
    <CommandDialog open={open} onOpenChange={setOpen} title="Commands" description="Go to an area or change the theme">
      <Command>
        <CommandInput placeholder="Search" />
        <CommandList>
          <CommandEmpty>No match</CommandEmpty>
          <CommandGroup heading="Go to">
            {NAV_ITEMS.map(({ href, label, icon: Icon }) => (
              <CommandItem key={href} value={`Go to ${label}`} onSelect={run(() => router.push(href))}>
                <Icon />
                {label}
              </CommandItem>
            ))}
          </CommandGroup>
          <CommandGroup heading="Theme">
            {THEMES.map(({ value, label, icon: Icon }) => (
              <CommandItem key={value} value={`${label} theme`} onSelect={run(() => setTheme(value))}>
                <Icon />
                {label}
              </CommandItem>
            ))}
          </CommandGroup>
        </CommandList>
      </Command>
    </CommandDialog>
  );
}
