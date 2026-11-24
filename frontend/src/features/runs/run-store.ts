/**
 * Per-file run state for the session: the environment and parameter values
 * chosen last (so Run repeats them) and the run last started from the file
 * (so its status stays in view).
 */
import { create } from "zustand";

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
  /** Records `settings` as the choice for `path`. */
  choose: (path: string, settings: RunSettings) => void;
  /** Records `id` as the run last started from `path`. */
  started: (path: string, id: string) => void;
};

/** The session's run state. */
export const useRunStore = create<RunStoreState>()((set) => ({
  settings: {},
  lastRun: {},
  choose: (path, settings) => set((s) => ({ settings: { ...s.settings, [path]: settings } })),
  started: (path, id) => set((s) => ({ lastRun: { ...s.lastRun, [path]: id } })),
}));
