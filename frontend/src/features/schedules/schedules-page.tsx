"use client";

import { useQuery, useQueryClient } from "@tanstack/react-query";
import { CalendarClock, Pencil, Plus, Trash2 } from "lucide-react";
import { useState } from "react";
import { toast } from "sonner";

import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Can } from "@/features/auth";
import { PageHeader, SectionEmpty } from "@/features/shell";
import { errorMessage } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { type LastFire, type ScheduleSummary, deleteSchedule, saveSchedule, scheduleQuery, schedulesQuery } from "./api";
import { wallTime } from "./describe";
import { EMPTY_FORM, type ScheduleForm, fromSchedule } from "./form";
import { ScheduleDialog } from "./schedule-dialog";

/** Words for what a schedule last did. */
const OUTCOME: Record<string, string> = {
  started: "Started",
  queued: "Queued",
  skipped: "Skipped (still running)",
  missed: "Missed",
  disabled: "Passed (disabled)",
  failed: "Failed",
};

/** The open editor: a new schedule, or a saved one with the ETag it was read at. */
type Editing = { form: ScheduleForm; etag: string | null } | null;

/**
 * The Schedules page: every schedule with when it next fires and what it
 * last did, plus create, edit and delete. The list refreshes on its own as
 * the scheduler fires.
 */
export function SchedulesPage() {
  const client = useQueryClient();
  const list = useQuery(schedulesQuery);
  const [editing, setEditing] = useState<Editing>(null);
  const [deleting, setDeleting] = useState<string | null>(null);

  /** Opens the editor on the saved schedule `name`, read fresh for its ETag. */
  const edit = async (name: string) => {
    try {
      const detail = await client.fetchQuery({ ...scheduleQuery(name), staleTime: 0 });
      if (!detail.schedule) return toast.error(`${name} has problems; fix its file first.`);
      setEditing({ form: fromSchedule(name, detail.schedule), etag: detail.etag });
    } catch (err) {
      toast.error(errorMessage(err));
    }
  };

  /** Saves from the editor; a message to show on failure. */
  const save = async (name: string, schedule: Parameters<typeof saveSchedule>[1]) => {
    try {
      await saveSchedule(name, schedule, editing?.etag ?? null);
    } catch (err) {
      throw new Error(errorMessage(err));
    }
    setEditing(null);
    toast.success(`Saved ${name}`);
    await client.invalidateQueries({ queryKey: smeltdKeys.schedules() });
  };

  /** Deletes the confirmed schedule. */
  const remove = async (name: string) => {
    setDeleting(null);
    try {
      await deleteSchedule(name);
      toast.success(`Deleted ${name}`);
    } catch (err) {
      toast.error(errorMessage(err));
    }
    await client.invalidateQueries({ queryKey: smeltdKeys.schedules() });
  };

  const rows = list.data ?? [];
  return (
    <>
      <PageHeader
        title="Schedules"
        action={
          <Can need="editor">
            <Button size="sm" onClick={() => setEditing({ form: EMPTY_FORM, etag: null })}>
              <Plus />
              New schedule
            </Button>
          </Can>
        }
      />
      {list.isError ? (
        <p role="alert" className="text-destructive p-4 text-sm">
          {errorMessage(list.error)}
        </p>
      ) : rows.length === 0 && list.isSuccess ? (
        <SectionEmpty icon={CalendarClock} title="No schedules" />
      ) : (
        <div className="overflow-auto p-4">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Runs</TableHead>
                <TableHead>When</TableHead>
                <TableHead>Next run</TableHead>
                <TableHead>Last</TableHead>
                <TableHead className="w-0" />
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((row) => (
                <ScheduleRow key={row.name} row={row} onEdit={() => void edit(row.name)} onDelete={() => setDeleting(row.name)} />
              ))}
            </TableBody>
          </Table>
        </div>
      )}
      <ScheduleDialog
        open={editing !== null}
        onClose={() => setEditing(null)}
        initial={editing?.form ?? EMPTY_FORM}
        editing={editing?.etag != null}
        onSave={save}
      />
      <AlertDialog open={deleting !== null} onOpenChange={(o) => !o && setDeleting(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Delete {deleting}?</AlertDialogTitle>
            <AlertDialogDescription>It stops firing. Runs it already started keep their history.</AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction variant="destructive" onClick={() => deleting && void remove(deleting)}>
              Delete
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </>
  );
}

/** One schedule's row; a file with problems shows them instead of its settings. */
function ScheduleRow({ row, onEdit, onDelete }: { row: ScheduleSummary; onEdit: () => void; onDelete: () => void }) {
  const s = row.schedule;
  const off = s?.enabled === false;
  return (
    <TableRow>
      <TableCell className="font-medium">
        {row.name}
        {off ? (
          <Badge variant="outline" className="ml-2">
            Off
          </Badge>
        ) : null}
        {!row.ok ? (
          <Badge variant="destructive" className="ml-2">
            Problems
          </Badge>
        ) : null}
      </TableCell>
      <TableCell className="font-mono text-xs">{s?.path ?? "—"}</TableCell>
      <TableCell>
        <span className="font-mono text-xs">{s?.cron ?? "—"}</span>
        {row.description ? <p className="text-muted-foreground text-xs">{row.description}</p> : null}
      </TableCell>
      <TableCell className="text-xs">
        {row.next_runs[0] && !off ? `${wallTime(row.next_runs[0])} ${s?.timezone ?? "UTC"}` : "—"}
      </TableCell>
      <TableCell className="text-xs">
        <LastOutcome last={row.last} />
      </TableCell>
      <TableCell>
        <div className="flex gap-1">
          <Can need="editor">
          <Button variant="ghost" size="icon" aria-label={`Edit ${row.name}`} disabled={!s} onClick={onEdit}>
            <Pencil />
          </Button>
          <Button variant="ghost" size="icon" aria-label={`Delete ${row.name}`} onClick={onDelete}>
            <Trash2 />
          </Button>
          </Can>
        </div>
      </TableCell>
    </TableRow>
  );
}

/** What a schedule last did and when (the state keeps UTC); a failure carries its reason. */
function LastOutcome({ last }: { last: LastFire }) {
  if (!last.outcome) return <span className="text-muted-foreground">Not fired yet</span>;
  const word = OUTCOME[last.outcome] ?? last.outcome;
  return (
    <span className={last.outcome === "failed" ? "text-destructive" : undefined} title={last.error ?? undefined}>
      {word}
      {last.fired_at ? ` · ${wallTime(last.fired_at)} UTC` : ""}
    </span>
  );
}
