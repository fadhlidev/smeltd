"use client";

/**
 * One run in full: its status with Stop while it goes and Rerun once it
 * ended, then tabs for what each step did, its log, the definition as it
 * ran, and what it was asked with. Follows the run live over its events
 * socket (or by polling) until it ends.
 */
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ArrowLeft, RotateCcw, Square } from "lucide-react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { toast } from "sonner";

import { YamlEditor } from "@/components/code";
import { Button } from "@/components/ui/button";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import {
  cancelRun,
  isFinished,
  LogPanel,
  type RunDetail,
  runQuery,
  RunStatus,
  statusDetail,
  useLiveRun,
  useRunEvents,
} from "@/features/runs";
import { errorMessage } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { definitionQuery, localTime, rerunRun, type RunFilter } from "./history";
import { listHref, runHref } from "./route";
import { RunSteps } from "./run-steps";

/** Rows of the "Asked with" list: label and text, only for what was set. */
export function askedRows(run: RunDetail): [string, string][] {
  const rows: [string, string][] = [
    ["Run id", run.run_id],
    ["Kind", run.kind],
    ["File", run.path ?? "Unsaved definition"],
    ["Started by", run.schedule ? `Schedule ${run.schedule}` : "By hand"],
    ["Started", localTime(run.started_at)],
  ];
  if (run.finished_at) rows.push(["Finished", localTime(run.finished_at)]);
  if (run.env) rows.push(["Environment", run.env]);
  if (run.timeout) rows.push(["Timeout", run.timeout]);
  if (run.rerun_of) rows.push(["Rerun of", run.rerun_of]);
  if (run.labels?.length) rows.push(["Labels", run.labels.join(", ")]);
  if (run.worker) rows.push(["Worker", run.worker]);
  for (const [name, value] of Object.entries(run.params ?? {}))
    rows.push([`\${${name}}`, typeof value === "string" ? value : JSON.stringify(value)]);
  return rows;
}

/** Props of {@link RunView}. */
export type RunViewProps = { runId: string; filter: RunFilter };

/** Run `runId`, with a way back to the list under `filter`. */
export function RunView({ runId, filter }: RunViewProps) {
  const client = useQueryClient();
  const router = useRouter();
  const socket = useRunEvents(runId);
  const run = useQuery(runQuery(runId, socket !== "open"));
  const live = useLiveRun(runId);
  const ended = run.data !== undefined && isFinished(run.data.status);

  const stop = useMutation({
    mutationFn: () => cancelRun(runId),
    onSuccess: () => void run.refetch(),
    onError: (err) => toast.error(`Couldn't stop: ${errorMessage(err)}`),
  });
  const rerun = useMutation({
    mutationFn: () => rerunRun(runId),
    onSuccess: (started) => {
      void client.invalidateQueries({ queryKey: smeltdKeys.runLists() });
      router.push(runHref(started.run_id, filter));
    },
    onError: (err) => toast.error(`Couldn't run again: ${errorMessage(err)}`),
  });

  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="flex flex-wrap items-center gap-2 border-b px-4 py-2">
        <Button variant="ghost" size="sm" asChild>
          <Link href={listHref(filter)}>
            <ArrowLeft /> All runs
          </Link>
        </Button>
        <h2 className="text-sm font-semibold">{run.data?.name ?? runId}</h2>
        {run.data && <RunStatus status={run.data.status} detail={statusDetail(run.data)} />}
        <span className="flex-1" />
        {run.data && !ended && (
          <Button
            variant="outline"
            size="sm"
            disabled={stop.isPending || run.data.status === "cancelling"}
            onClick={() => stop.mutate()}
          >
            <Square /> Stop
          </Button>
        )}
        {ended && (
          <Button size="sm" disabled={rerun.isPending} onClick={() => rerun.mutate()} title="Run it again with the same values and definition">
            <RotateCcw /> Rerun
          </Button>
        )}
      </div>
      {run.isError ? (
        <p role="alert" className="p-4 text-sm text-destructive">
          {errorMessage(run.error)}
        </p>
      ) : run.data ? (
        <Tabs defaultValue="steps" className="min-h-0 flex-1 gap-0">
          <TabsList variant="line" className="h-9 w-full flex-none justify-start rounded-none border-b px-2">
            <TabsTrigger value="steps" className="flex-none px-2">
              Steps
            </TabsTrigger>
            <TabsTrigger value="log" className="flex-none px-2">
              Log
            </TabsTrigger>
            <TabsTrigger value="definition" className="flex-none px-2">
              Definition
            </TabsTrigger>
            <TabsTrigger value="asked" className="flex-none px-2">
              Asked with
            </TabsTrigger>
          </TabsList>
          <TabsContent value="steps" className="min-h-0 overflow-auto p-4">
            <RunSteps run={run.data} live={live} />
          </TabsContent>
          <TabsContent value="log" className="min-h-0">
            <LogPanel runId={runId} />
          </TabsContent>
          <TabsContent value="definition" className="min-h-0">
            <RunDefinition runId={runId} />
          </TabsContent>
          <TabsContent value="asked" className="min-h-0 overflow-auto p-4">
            <dl className="grid grid-cols-[max-content_1fr] gap-x-6 gap-y-1 text-sm">
              {askedRows(run.data).map(([label, text]) => (
                <div key={label} className="contents">
                  <dt className="text-muted-foreground">{label}</dt>
                  <dd className="font-mono break-all">{text}</dd>
                </div>
              ))}
            </dl>
          </TabsContent>
        </Tabs>
      ) : null}
    </div>
  );
}

/** The definition text run `runId` ran, read-only; says so when it wasn't kept. */
function RunDefinition({ runId }: { runId: string }) {
  const def = useQuery(definitionQuery(runId));
  if (def.isError)
    return (
      <p role="alert" className="p-4 text-sm text-destructive">
        {errorMessage(def.error)}
      </p>
    );
  if (def.data === null) return <p className="p-4 text-sm text-muted-foreground">The definition this run ran wasn&apos;t kept.</p>;
  if (def.data === undefined) return null;
  return <YamlEditor value={def.data} label="Definition as it ran" readOnly />;
}
