"use client";

/**
 * The run panel under the editor: tabs for the last run's log, node
 * previews, and (while the run is held at a breakpoint) what paused it,
 * with a toolbar toggle to open and close it.
 */
import { useQuery } from "@tanstack/react-query";
import { PanelBottom } from "lucide-react";

import { Button } from "@/components/ui/button";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";

import { runQuery } from "./api";
import { LogPanel } from "./log-panel";
import { type PanelTab, usePanelStore } from "./panel-store";
import { PausedPanel } from "./paused-panel";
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

/** The panel, when open: the log of `path`'s last run, previews of its steps, and its pause. */
export function RunPanel({ path, text, steps }: RunPanelProps) {
  const open = usePanelStore((s) => s.open);
  const tab = usePanelStore((s) => s.tab);
  const runId = useRunStore((s) => s.lastRun[path]);
  // Reads what the run controls fetch or the socket writes.
  const { data: run } = useQuery({ ...runQuery(runId ?? "", false), enabled: false });
  const paused = run?.status === "paused";
  if (!open) return null;
  const shown = (tab === "preview" && steps === null) || (tab === "paused" && !paused) ? "logs" : tab;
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
          {paused && (
            <TabsTrigger value="paused" className="flex-none px-2">
              Paused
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
        {paused && (
          <TabsContent value="paused" className="min-h-0">
            <PausedPanel runId={runId} />
          </TabsContent>
        )}
      </Tabs>
    </section>
  );
}
