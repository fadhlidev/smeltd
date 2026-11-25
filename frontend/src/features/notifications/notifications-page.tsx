"use client";

import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Bell, Pencil, Plus, Trash2 } from "lucide-react";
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

import {
  type LastSent,
  type Notification,
  type NotificationSummary,
  type RunEvent,
  deleteNotification,
  notificationQuery,
  notificationsQuery,
  saveNotification,
  testNotification,
} from "./api";
import { destination, utcTime } from "./describe";
import { EMPTY_FORM, type NotificationForm, fromNotification } from "./form";
import { NotificationDialog } from "./notification-dialog";

/** The open editor: a new notification, or a saved one with the ETag it was read at. */
type Editing = { form: NotificationForm; etag: string | null } | null;

/**
 * The Notifications page: every notification with where it goes, when, and
 * whether its last send got through, plus create, edit, test and delete.
 * The list refreshes on its own as runs end.
 */
export function NotificationsPage() {
  const client = useQueryClient();
  const list = useQuery(notificationsQuery);
  const [editing, setEditing] = useState<Editing>(null);
  const [deleting, setDeleting] = useState<string | null>(null);

  /** Opens the editor on the saved notification `name`, read fresh for its ETag. */
  const edit = async (name: string) => {
    try {
      const detail = await client.fetchQuery({ ...notificationQuery(name), staleTime: 0 });
      if (!detail.notification) return toast.error(`${name} has problems; fix its file first.`);
      setEditing({ form: fromNotification(name, detail.notification), etag: detail.etag });
    } catch (err) {
      toast.error(errorMessage(err));
    }
  };

  /** Saves from the editor; rejects with a message to show. */
  const save = async (name: string, notification: Notification) => {
    try {
      await saveNotification(name, notification, editing?.etag ?? null);
    } catch (err) {
      throw new Error(errorMessage(err));
    }
    setEditing(null);
    toast.success(`Saved ${name}`);
    await client.invalidateQueries({ queryKey: smeltdKeys.notifications() });
  };

  /** Sends a test from the editor; rejects with a message to show. */
  const test = async (name: string, notification: Notification, event: RunEvent) => {
    try {
      return await testNotification(name, notification, event);
    } catch (err) {
      throw new Error(errorMessage(err));
    }
  };

  /** Deletes the confirmed notification. */
  const remove = async (name: string) => {
    setDeleting(null);
    try {
      await deleteNotification(name);
      toast.success(`Deleted ${name}`);
    } catch (err) {
      toast.error(errorMessage(err));
    }
    await client.invalidateQueries({ queryKey: smeltdKeys.notifications() });
  };

  const rows = list.data ?? [];
  return (
    <>
      <PageHeader
        title="Notifications"
        action={
          <Can need="editor">
            <Button size="sm" onClick={() => setEditing({ form: EMPTY_FORM, etag: null })}>
              <Plus />
              New notification
            </Button>
          </Can>
        }
      />
      {list.isError ? (
        <p role="alert" className="text-destructive p-4 text-sm">
          {errorMessage(list.error)}
        </p>
      ) : rows.length === 0 && list.isSuccess ? (
        <SectionEmpty icon={Bell} title="No notifications" />
      ) : (
        <div className="overflow-auto p-4">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Sends</TableHead>
                <TableHead>When a run</TableHead>
                <TableHead>Last sent</TableHead>
                <TableHead className="w-0" />
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((row) => (
                <NotificationRow key={row.name} row={row} onEdit={() => void edit(row.name)} onDelete={() => setDeleting(row.name)} />
              ))}
            </TableBody>
          </Table>
        </div>
      )}
      <NotificationDialog
        open={editing !== null}
        onClose={() => setEditing(null)}
        initial={editing?.form ?? EMPTY_FORM}
        editing={editing?.etag != null}
        onSave={save}
        onTest={test}
      />
      <AlertDialog open={deleting !== null} onOpenChange={(o) => !o && setDeleting(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Delete {deleting}?</AlertDialogTitle>
            <AlertDialogDescription>Runs that end from now on no longer send it.</AlertDialogDescription>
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

/** One notification's row; a file with problems shows that instead of its settings. */
function NotificationRow({ row, onEdit, onDelete }: { row: NotificationSummary; onEdit: () => void; onDelete: () => void }) {
  const n = row.notification;
  return (
    <TableRow>
      <TableCell className="font-medium">
        {row.name}
        {n?.enabled === false ? (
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
      <TableCell className="text-xs">{n ? destination(n) : "—"}</TableCell>
      <TableCell className="text-xs">{n ? (n.on ?? ["failed"]).join(", ") : "—"}</TableCell>
      <TableCell className="text-xs">
        <LastOutcome last={row.last} />
      </TableCell>
      <TableCell>
        <div className="flex gap-1">
          <Can need="editor">
          <Button variant="ghost" size="icon" aria-label={`Edit ${row.name}`} disabled={!n} onClick={onEdit}>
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

/** Whether the last send got through, about which run ending and when; a failure carries its reason. */
function LastOutcome({ last }: { last: LastSent }) {
  if (last.ok == null) return <span className="text-muted-foreground">Not sent yet</span>;
  const when = last.sent_at ? ` · ${utcTime(last.sent_at)}` : "";
  const about = last.event ? ` (${last.event})` : "";
  return (
    <span className={last.ok ? undefined : "text-destructive"} title={last.error ?? undefined}>
      {last.ok ? "Sent" : "Failed"}
      {about}
      {when}
    </span>
  );
}
