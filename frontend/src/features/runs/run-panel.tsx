"use client";

/**
 * The run panel under the editor: tabs for the last run's log and for
 * node previews, with a toolbar toggle to open and close it.
 */
import { PanelBottom } from "lucide-react";

import { Button } from "@/components/ui/button";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";

import { LogPanel } from "./log-panel";
import { type PanelTab, usePanelStore } from "./panel-store";
import { PreviewPanel } from "./preview-panel";
import { useRunStore } from "./run-store";

/** Toolbar button opening and closing the run panel. */
export function RunPanelToggle() {
  const open = usePanelStore((s) => s.open);
  return (
    <Button
      variant={open ? "secondary" : "ghost"}
      size="sm"
      aria-pressed={open}
      onClick={() => usePanelStore.getState().toggle()}
      title="Show the run log and node previews"
    >
      <PanelBottom /> Output
    </Button>
  );
}

/** Props of {@link RunPanel}. */
export type RunPanelProps = {
  path: string;
  /** The text on screen. */
  text: string;
  /** Ids of the steps; `null` for a workflow (tasks pass no records, so no preview). */
  steps: readonly string[] | null;
};

/** The panel, when open: the log of `path`'s last run, and previews of its steps. */
export function RunPanel({ path, text, steps }: RunPanelProps) {
  const open = usePanelStore((s) => s.open);
  const tab = usePanelStore((s) => s.tab);
  const runId = useRunStore((s) => s.lastRun[path]);
  if (!open) return null;
  const shown = steps === null ? "logs" : tab;
  return (
    <section aria-label="Run output" className="flex h-64 flex-none flex-col border-t">
      <Tabs value={shown} onValueChange={(v) => usePanelStore.getState().show(v as PanelTab)} className="min-h-0 flex-1 gap-0">
        <TabsList variant="line" className="h-8 w-full flex-none justify-start rounded-none border-b px-1">
          <TabsTrigger value="logs" className="flex-none px-2">
            Log
          </TabsTrigger>
          {steps !== null && (
            <TabsTrigger value="preview" className="flex-none px-2">
              Preview
            </TabsTrigger>
          )}
        </TabsList>
        <TabsContent value="logs" className="min-h-0">
          <LogPanel runId={runId} />
        </TabsContent>
        {steps !== null && (
          <TabsContent value="preview" className="min-h-0">
            <PreviewPanel key={path} path={path} text={text} steps={steps} />
          </TabsContent>
        )}
      </Tabs>
    </section>
  );
}
