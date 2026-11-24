"use client";

/**
 * The preview tab of the run panel: pick a step (and whether to see what
 * it rejects), then the first records it sends, from running the part of
 * the pipeline that feeds it on the text on screen.
 */
import { useQuery } from "@tanstack/react-query";
import { Eye } from "lucide-react";
import { useState } from "react";

import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { NativeSelect, NativeSelectOption } from "@/components/ui/native-select";
import { errorMessage } from "@/lib/smeltd/http";

import { DataGrid, type GridRecord } from "./data-grid";
import { usePanelStore } from "./panel-store";
import { type PreviewRequest, previewQuery, previewRequest } from "./preview";
import { NO_SETTINGS, useRunStore } from "./run-store";

/** Props of {@link PreviewPanel}. */
export type PreviewPanelProps = {
  path: string;
  /** The text on screen: what the preview runs. */
  text: string;
  /** Ids of the pipeline's steps, to pick from. */
  steps: readonly string[];
};

/** Step picker and the grid of the preview last asked for in `path`. */
export function PreviewPanel({ path, text, steps }: PreviewPanelProps) {
  const asked = usePanelStore((s) => s.previews[path]);
  const settings = useRunStore((s) => s.settings[path] ?? NO_SETTINGS);
  const [node, setNode] = useState(asked?.node ?? steps[0] ?? "");
  const [errors, setErrors] = useState(asked?.errors ?? false);
  const [problem, setProblem] = useState<string | null>(null);
  const chosen = steps.includes(node) ? node : (steps[0] ?? "");

  /** Asks for the preview of the chosen step with the file's run settings. */
  const onPreview = () => {
    try {
      usePanelStore.getState().preview(path, previewRequest(path, text, settings, chosen, errors));
      setProblem(null);
    } catch (err) {
      setProblem(errorMessage(err));
    }
  };

  return (
    <div className="flex h-full min-h-0 flex-col">
      <div className="flex flex-none items-center gap-3 border-b px-2 py-1 text-xs">
        <Label htmlFor="preview-step">Step</Label>
        <NativeSelect id="preview-step" size="sm" value={chosen} onChange={(e) => setNode(e.target.value)}>
          {steps.map((s) => (
            <NativeSelectOption key={s} value={s}>
              {s}
            </NativeSelectOption>
          ))}
        </NativeSelect>
        <Label className="gap-1">
          <input type="checkbox" checked={errors} onChange={(e) => setErrors(e.target.checked)} /> Rejected records
        </Label>
        <Button size="xs" variant="outline" disabled={chosen === ""} onClick={onPreview}>
          <Eye /> Preview
        </Button>
        {problem && <span className="text-destructive">{problem}</span>}
      </div>
      <div className="min-h-0 flex-1">{asked ? <PreviewResult request={asked} /> : <Hint text="Pick a step and preview its first records." />}</div>
    </div>
  );
}

/** A muted one-line note filling the result area. */
function Hint({ text, tone = "text-muted-foreground" }: { text: string; tone?: string }) {
  return <p className={`p-3 text-sm ${tone}`}>{text}</p>;
}

/** The answer of `request`: loading, why it failed, or its records in a grid. */
export function PreviewResult({ request }: { request: PreviewRequest }) {
  const preview = useQuery(previewQuery(request));
  if (preview.isPending) return <Hint text={`Previewing ${request.node}…`} />;
  if (preview.isError) return <Hint tone="text-destructive" text={`Couldn't preview: ${errorMessage(preview.error)}`} />;
  const answer = preview.data;
  if (answer.error) return <Hint tone="text-destructive" text={`${answer.node}: ${answer.error.summary}`} />;
  if (answer.cancelled) return <Hint text="The preview was stopped." />;
  const what = request.errors ? "rejected records" : "records";
  const count = `${answer.records.length}${answer.complete ? "" : "+"} ${what} from ${answer.node}`;
  if (answer.records.length === 0) return <Hint text={`No ${what} from ${answer.node}.`} />;
  return (
    <div className="flex h-full min-h-0 flex-col">
      <p className="flex-none px-2 py-0.5 text-xs text-muted-foreground">{count}</p>
      <div className="min-h-0 flex-1">
        <DataGrid label={`Preview of ${answer.node}`} columns={answer.columns} records={answer.records as GridRecord[]} />
      </div>
    </div>
  );
}
