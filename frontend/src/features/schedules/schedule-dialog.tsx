"use client";

import { useQuery } from "@tanstack/react-query";
import { ChevronRight } from "lucide-react";
import { type FormEvent, type ReactNode, useState } from "react";

import { Button } from "@/components/ui/button";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { NativeSelect, NativeSelectOption } from "@/components/ui/native-select";
import { Textarea } from "@/components/ui/textarea";
import { fileTreeQuery } from "@/features/explorer";
import { environmentsQuery } from "@/features/runs";

import type { Schedule } from "./api";
import { CronPreview } from "./cron-preview";
import { type ScheduleForm, nameProblem, toSchedule } from "./form";

/** Props of {@link ScheduleDialog}. */
export type ScheduleDialogProps = {
  open: boolean;
  onClose: () => void;
  /** The form to start from. */
  initial: ScheduleForm;
  /** True when editing a saved schedule: its name is then fixed. */
  editing: boolean;
  /** Saves the schedule under `name`; rejects with a message to show. */
  onSave: (name: string, schedule: Schedule) => Promise<void>;
};

/** Definition files a schedule can run. */
const RUNNABLE = /\.(pipeline|workflow)\.ya?ml$/;

/**
 * Creates or edits a schedule: name, definition and cron pattern up front,
 * everything optional under a closed "Advanced". The pattern previews live.
 */
export function ScheduleDialog({ open, onClose, initial, editing, onSave }: ScheduleDialogProps) {
  return (
    <Dialog open={open} onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>{editing ? `Schedule ${initial.name}` : "New schedule"}</DialogTitle>
          <DialogDescription>Runs a pipeline or workflow on a cron pattern.</DialogDescription>
        </DialogHeader>
        {open && <EditorForm initial={initial} editing={editing} onSave={onSave} />}
      </DialogContent>
    </Dialog>
  );
}

/** The form inside the dialog; mounted per opening so it starts from `initial`. */
function EditorForm({ initial, editing, onSave }: Pick<ScheduleDialogProps, "initial" | "editing" | "onSave">) {
  const [form, setForm] = useState(initial);
  const [problem, setProblem] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const files = useQuery(fileTreeQuery);
  const envs = useQuery(environmentsQuery);
  const paths = withChosen(
    (files.data ?? []).filter((f) => f.kind === "file" && RUNNABLE.test(f.path)).map((f) => f.path),
    form.path,
  );
  const envNames = withChosen(envs.data ?? [], form.env);
  const badName = editing ? null : nameProblem(form.name);

  /** Sets one field. */
  const set = <K extends keyof ScheduleForm>(key: K, value: ScheduleForm[K]) =>
    setForm((old) => ({ ...old, [key]: value }));

  /** Checks the form and hands the schedule over; shows why when it can't. */
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    if (badName) return setProblem(badName);
    let schedule: Schedule;
    try {
      schedule = toSchedule(form);
    } catch (err) {
      return setProblem((err as Error).message);
    }
    setSaving(true);
    try {
      await onSave(form.name, schedule);
    } catch (err) {
      setProblem((err as Error).message);
    } finally {
      setSaving(false);
    }
  };

  return (
    <form onSubmit={submit} className="flex flex-col gap-4">
      <Field id="schedule-name" label="Name">
        <Input
          id="schedule-name"
          value={form.name}
          disabled={editing}
          required
          aria-invalid={form.name !== "" && badName !== null}
          onChange={(e) => set("name", e.target.value)}
        />
      </Field>
      <Field id="schedule-path" label="Runs">
        <NativeSelect id="schedule-path" className="w-full" required value={form.path} onChange={(e) => set("path", e.target.value)}>
          <NativeSelectOption value="">Choose a definition</NativeSelectOption>
          {paths.map((p) => (
            <NativeSelectOption key={p} value={p}>
              {p}
            </NativeSelectOption>
          ))}
        </NativeSelect>
      </Field>
      <div className="grid gap-4 sm:grid-cols-2">
        <Field id="schedule-cron" label="Cron pattern">
          <Input id="schedule-cron" className="font-mono" required value={form.cron} onChange={(e) => set("cron", e.target.value)} />
        </Field>
        <Field id="schedule-tz" label="Time zone">
          <Input id="schedule-tz" value={form.timezone} placeholder="UTC" onChange={(e) => set("timezone", e.target.value)} />
        </Field>
      </div>
      <CronPreview cron={form.cron} timezone={form.timezone} />
      <label className="flex items-center gap-2 text-sm">
        <input type="checkbox" checked={form.enabled} onChange={(e) => set("enabled", e.target.checked)} />
        Enabled
      </label>
      <Collapsible>
        <CollapsibleTrigger asChild>
          <Button type="button" variant="ghost" size="sm" className="group/adv -ml-2">
            <ChevronRight className="transition-transform group-data-[state=open]/adv:rotate-90" />
            Advanced
          </Button>
        </CollapsibleTrigger>
        <CollapsibleContent className="flex flex-col gap-4 pt-2">
          <Field id="schedule-env" label="Environment">
            <NativeSelect id="schedule-env" className="w-full" value={form.env} onChange={(e) => set("env", e.target.value)}>
              <NativeSelectOption value="">None</NativeSelectOption>
              {envNames.map((n) => (
                <NativeSelectOption key={n} value={n}>
                  {n}
                </NativeSelectOption>
              ))}
            </NativeSelect>
          </Field>
          <Field id="schedule-params" label="Parameters" hint="One NAME=value per line.">
            <Textarea id="schedule-params" className="font-mono" value={form.params} onChange={(e) => set("params", e.target.value)} />
          </Field>
          <Field id="schedule-timeout" label="Timeout" hint="E.g. 30m or 2h; empty for none.">
            <Input id="schedule-timeout" value={form.timeout} onChange={(e) => set("timeout", e.target.value)} />
          </Field>
          <div className="grid gap-4 sm:grid-cols-2">
            <Field id="schedule-overlap" label="While the last run goes" hint="What a fire does if the previous run hasn't ended.">
              <NativeSelect
                id="schedule-overlap"
                className="w-full"
                value={form.overlap}
                onChange={(e) => set("overlap", e.target.value as ScheduleForm["overlap"])}
              >
                <NativeSelectOption value="skip">Skip the fire</NativeSelectOption>
                <NativeSelectOption value="queue">Run after it</NativeSelectOption>
              </NativeSelect>
            </Field>
            <Field id="schedule-misfire" label="Missed fires" hint="Fires missed while the server was down.">
              <NativeSelect
                id="schedule-misfire"
                className="w-full"
                value={form.misfire}
                onChange={(e) => set("misfire", e.target.value as ScheduleForm["misfire"])}
              >
                <NativeSelectOption value="run_once">Run once</NativeSelectOption>
                <NativeSelectOption value="skip">Skip them</NativeSelectOption>
              </NativeSelect>
            </Field>
          </div>
        </CollapsibleContent>
      </Collapsible>
      {problem ? (
        <p role="alert" className="text-destructive text-sm">
          {problem}
        </p>
      ) : null}
      <DialogFooter>
        <Button type="submit" disabled={saving}>
          Save
        </Button>
      </DialogFooter>
    </form>
  );
}

/** A labelled input with an optional hint under it. */
function Field({ id, label, hint, children }: { id: string; label: string; hint?: string; children: ReactNode }) {
  return (
    <div className="flex flex-col gap-1.5">
      <Label htmlFor={id}>{label}</Label>
      {children}
      {hint ? <p className="text-muted-foreground text-xs">{hint}</p> : null}
    </div>
  );
}

/** `options` plus `chosen` when it isn't among them (a file since removed stays visible). */
function withChosen(options: string[], chosen: string): string[] {
  return chosen === "" || options.includes(chosen) ? options : [...options, chosen];
}
