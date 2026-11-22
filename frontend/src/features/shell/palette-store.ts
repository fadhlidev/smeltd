import { create } from "zustand";

/** Open state of the command palette, shared by its hotkey and its buttons. */
export type PaletteState = {
  /** The palette dialog is showing. */
  open: boolean;
  /** Shows or hides the palette. */
  setOpen: (open: boolean) => void;
  /** Flips the palette (what ⌘K / Ctrl+K does). */
  toggle: () => void;
};

/**
 * Store for the command palette. UI state only, never server data, so it
 * lives in zustand rather than the query cache.
 */
export const usePaletteStore = create<PaletteState>()((set) => ({
  open: false,
  setOpen: (open) => set({ open }),
  toggle: () => set((s) => ({ open: !s.open })),
}));
