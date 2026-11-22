import { create } from "zustand";

import { isUnder, movedPath } from "./paths";

/** The files open as tabs and which one shows. UI state only, never file content. */
export type TabsState = {
  /** Open files, in tab order. */
  paths: string[];
  /** The tab showing, or `null` when none is open. */
  active: string | null;
  /** Shows `path`, adding its tab at the end if it isn't open yet. */
  open: (path: string) => void;
  /** Closes `path`; if it was showing, its right neighbour (else left) shows next. */
  close: (path: string) => void;
  /** Follows a rename: tabs of `from` and of files under it take the new paths. */
  moved: (from: string, to: string) => void;
  /** Closes the tabs of `path` and of every file under it (a deleted folder). */
  removed: (path: string) => void;
};

/** Store of the open file tabs, shared by the explorer tree and the tab bar. */
export const useTabsStore = create<TabsState>()((set) => ({
  paths: [],
  active: null,
  open: (path) => set((s) => ({ paths: s.paths.includes(path) ? s.paths : [...s.paths, path], active: path })),
  close: (path) =>
    set((s) => {
      const at = s.paths.indexOf(path);
      if (at < 0) return s;
      const paths = s.paths.filter((p) => p !== path);
      const active = s.active === path ? (paths[at] ?? paths[at - 1] ?? null) : s.active;
      return { paths, active };
    }),
  moved: (from, to) =>
    set((s) => ({
      paths: s.paths.map((p) => movedPath(p, from, to)),
      active: s.active === null ? null : movedPath(s.active, from, to),
    })),
  removed: (path) =>
    set((s) => {
      const paths = s.paths.filter((p) => !isUnder(p, path));
      const gone = s.active !== null && isUnder(s.active, path);
      return { paths, active: gone ? (paths.at(-1) ?? null) : s.active };
    }),
}));
