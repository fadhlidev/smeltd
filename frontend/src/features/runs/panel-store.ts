/**
 * Session state of the run panel under the editor: whether it is open,
 * which tab shows, and per file the preview last asked for.
 */
import { create } from "zustand";

import type { PreviewRequest } from "./preview";

/** Tabs of the run panel; `paused` shows only while the run is held at a breakpoint. */
export type PanelTab = "logs" | "preview" | "paused";

/** Run panel state. */
export type PanelState = {
  open: boolean;
  tab: PanelTab;
  /** Preview last asked for, by file path. */
  previews: Record<string, PreviewRequest>;
  /** Opens the panel on `tab`. */
  show: (tab: PanelTab) => void;
  /** Opens or closes the panel. */
  toggle: () => void;
  /** Asks for `request` as `path`'s preview and shows it. */
  preview: (path: string, request: PreviewRequest) => void;
};

/** The session's run panel state; closed, on the logs, until asked. */
export const usePanelStore = create<PanelState>()((set) => ({
  open: false,
  tab: "logs",
  previews: {},
  show: (tab) => set({ open: true, tab }),
  toggle: () => set((s) => ({ open: !s.open })),
  preview: (path, request) => set((s) => ({ open: true, tab: "preview", previews: { ...s.previews, [path]: request } })),
}));
