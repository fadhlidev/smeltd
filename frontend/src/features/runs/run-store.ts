/**
 * Per-file run state for the session: the environment and parameter values
 * chosen last (so Run repeats them), the run last started from the file
 * (so its status stays in view), and its breakpoints by step.
 */
import { create } from "zustand";

import type { Breakpoint } from "./breakpoints";

/** The choices for one file. */
export type RunSettings = {
  /** Environment name, `null` for none. */
  env: string | null;
  /** Typed parameter values by name, as text. */
  params: Record<string, string>;
};

/** Settings of a file nothing was chosen for yet. */
export const NO_SETTINGS: RunSettings = { env: null, params: {} };

/** Run state per file path. */
export type RunStoreState = {
  settings: Record<string, RunSettings>;
  /** Id of the run last started from each file. */
  lastRun: Record<string, string>;
  /** Breakpoints of each file, by step id. */
  breakpoints: Record<string, Record<string, Breakpoint>>;
  /** Records `settings` as the choice for `path`. */
  choose: (path: string, settings: RunSettings) => void;
  /** Records `id` as the run last started from `path`. */
  started: (path: string, id: string) => void;
  /** Sets `bp` as the breakpoint of its step in `path`, replacing any. */
  setBreakpoint: (path: string, bp: Breakpoint) => void;
  /** Removes the breakpoint of `step` in `path`, if any. */
  clearBreakpoint: (path: string, step: string) => void;
};

/** The session's run state. */
export const useRunStore = create<RunStoreState>()((set) => ({
  settings: {},
  lastRun: {},
  choose: (path, settings) => set((s) => ({ settings: { ...s.settings, [path]: settings } })),
  started: (path, id) => set((s) => ({ lastRun: { ...s.lastRun, [path]: id } })),
  breakpoints: {},
  setBreakpoint: (path, bp) =>
    set((s) => ({ breakpoints: { ...s.breakpoints, [path]: { ...s.breakpoints[path], [bp.step]: bp } } })),
  clearBreakpoint: (path, step) =>
    set((s) => {
      const rest = { ...s.breakpoints[path] };
      delete rest[step];
      return { breakpoints: { ...s.breakpoints, [path]: rest } };
    }),
}));
