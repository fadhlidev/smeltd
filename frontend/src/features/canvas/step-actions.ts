"use client";

/**
 * What the editor lets you do with one step from its context menu. The
 * canvas has no say in it: the editor around it provides the actions, and
 * a step without any shows no menu.
 */
import { createContext, useContext } from "react";

/** Actions on a step, by its id. */
export type StepActions = {
  /** Shows the first records step `id` sends, or rejects with `errors`. */
  preview?: (id: string, errors: boolean) => void;
  /** Opens the breakpoint of step `id` for editing. */
  breakpoint?: (id: string) => void;
};

/** The actions in reach; none outside an editor. */
export const StepActionsContext = createContext<StepActions>({});

/** The step actions the surrounding editor provides. */
export function useStepActions(): StepActions {
  return useContext(StepActionsContext);
}
