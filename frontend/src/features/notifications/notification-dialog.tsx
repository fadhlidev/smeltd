"use client";

import { ChevronRight } from "lucide-react";
import { type FormEvent, type ReactNode, useState } from "react";

import { Button } from "@/components/ui/button";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { NativeSelect, NativeSelectOption } from "@/components/ui/native-select";
import { Textarea } from "@/components/ui/textarea";

import type { Notification, RunEvent, TestSent } from "./api";
import { EVENTS, type NotificationForm, nameProblem, toNotification } from "./form";

/** Props of {@link NotificationDialog}. */
export type NotificationDialogProps = {
  open: boolean;
  onClose: () => void;
  /** The form to start from. */
  initial: NotificationForm;
  /** True when editing a saved notification: its name is then fixed. */
  editing: boolean;
  /** Saves the notification under `name`; rejects with a message to show. */
  onSave: (name: string, notification: Notification) => Promise<void>;
  /** Sends the notification now about a made-up run; rejects with a message to show. */
  onTest: (name: string, notification: Notification, event: RunEvent) => Promise<TestSent>;
};

/** Words for each way a run ends. */
const EVENT_LABEL: Record<RunEvent, string> = {
  succeeded: "Succeeded",
  failed: "Failed",
  cancelled: "Cancelled",
};

/**
 * Creates or edits a notification: name, channel, when it goes and where
 * up front, everything optional under a closed "Advanced". "Send test"
 * tries the form as it stands without saving it.
 */
export function NotificationDialog({ open, onClose, initial, editing, onSave, onTest }: NotificationDialogProps) {
  return (
    <Dialog open={open} onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>{editing ? `Notification ${initial.name}` : "New notification"}</DialogTitle>
          <DialogDescription>Sends a webhook or an email when a run ends.</DialogDescription>
        </DialogHeader>
        {open && <EditorForm initial={initial} editing={editing} onSave={onSave} onTest={onTest} />}
      </DialogContent>
    </Dialog>
  );
}

/** What the last test send said. */
type TestState = { ok: boolean; text: string } | null;

/** The form inside the dialog; mounted per opening so it starts from `initial`. */
function EditorForm({ initial, editing, onSave, onTest }: Omit<NotificationDialogProps, "open" | "onClose">) {
  const [form, setForm] = useState(initial);
  const [problem, setProblem] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [tested, setTested] = useState<TestState>(null);
  const badName = editing ? null : nameProblem(form.name);

  /** Sets one field. */
  const set = <K extends keyof NotificationForm>(key: K, value: NotificationForm[K]) =>
    setForm((old) => ({ ...old, [key]: value }));

  /** Turns the run ending `e` on or off. */
  const toggle = (e: RunEvent, on: boolean) =>
    setForm((old) => ({ ...old, on: on ? [...old.on, e] : old.on.filter((x) => x !== e) }));

  /** The notification the form describes, or `null` after showing why there is none. */
  const built = (): Notification | null => {
    try {
      return toNotification(form);
    } catch (err) {
      setProblem((err as Error).message);
      return null;
    }
  };

  /** Checks the form and hands the notification over; shows why when it can't. */
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    if (badName) return setProblem(badName);
    const n = built();
    if (!n) return;
    setBusy(true);
    try {
      await onSave(form.name, n);
    } catch (err) {
      setProblem((err as Error).message);
    } finally {
      setBusy(false);
    }
  };

  /** Sends the form as it stands about a run that ended the first picked way. */
  const test = async () => {
    setTested(null);
    const n = built();
    if (!n) return;
    setProblem(null);
    setBusy(true);
    try {
      const res = await onTest(form.name, n, n.on?.[0] ?? "failed");
      setTested(res.ok ? { ok: true, text: "Test sent." } : { ok: false, text: res.error ?? "It couldn't be sent." });
    } catch (err) {
      setTested({ ok: false, text: (err as Error).message });
    } finally {
      setBusy(false);
    }
  };

  const webhook = form.kind === "webhook";
  return (
    <form onSubmit={submit} className="flex flex-col gap-4">
      <div className="grid gap-4 sm:grid-cols-2">
        <Field id="notification-name" label="Name">
          <Input
            id="notification-name"
            value={form.name}
            disabled={editing}
            required
            aria-invalid={form.name !== "" && badName !== null}
            onChange={(e) => set("name", e.target.value)}
          />
        </Field>
        <Field id="notification-kind" label="Send">
          <NativeSelect
            id="notification-kind"
            className="w-full"
            value={form.kind}
            onChange={(e) => set("kind", e.target.value as NotificationForm["kind"])}
          >
            <NativeSelectOption value="webhook">Webhook</NativeSelectOption>
            <NativeSelectOption value="email">Email</NativeSelectOption>
          </NativeSelect>
        </Field>
      </div>
      <fieldset className="flex flex-wrap items-center gap-4 text-sm">
        <legend className="mb-1.5 text-sm font-medium">When a run</legend>
        {EVENTS.map((e) => (
          <label key={e} className="flex items-center gap-2">
            <input type="checkbox" checked={form.on.includes(e)} onChange={(ev) => toggle(e, ev.target.checked)} />
            {EVENT_LABEL[e]}
          </label>
        ))}
      </fieldset>
      {webhook ? (
        <div className="grid gap-4 sm:grid-cols-[1fr_auto]">
          <Field id="notification-url" label="URL" hint="A chat webhook URL is a key: give it as ${secret:NAME}.">
            <Input id="notification-url" required value={form.url} onChange={(e) => set("url", e.target.value)} />
          </Field>
          <Field id="notification-format" label="Format">
            <NativeSelect
              id="notification-format"
              className="w-full"
              value={form.format}
              onChange={(e) => set("format", e.target.value as NotificationForm["format"])}
            >
              <NativeSelectOption value="json">JSON</NativeSelectOption>
              <NativeSelectOption value="slack">Slack</NativeSelectOption>
              <NativeSelectOption value="teams">Teams</NativeSelectOption>
              <NativeSelectOption value="text">Plain text</NativeSelectOption>
            </NativeSelect>
          </Field>
        </div>
      ) : (
        <>
          <Field id="notification-host" label="SMTP server">
            <Input id="notification-host" required value={form.host} onChange={(e) => set("host", e.target.value)} />
          </Field>
          <div className="grid gap-4 sm:grid-cols-2">
            <Field id="notification-from" label="From">
              <Input id="notification-from" required value={form.from} onChange={(e) => set("from", e.target.value)} />
            </Field>
            <Field id="notification-to" label="To" hint="One address per line.">
              <Textarea id="notification-to" required value={form.to} onChange={(e) => set("to", e.target.value)} />
            </Field>
          </div>
        </>
      )}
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
          <div className="grid gap-4 sm:grid-cols-2">
            <Field id="notification-paths" label="Only these files" hint="One project path per line; empty for every run.">
              <Textarea id="notification-paths" className="font-mono" value={form.paths} onChange={(e) => set("paths", e.target.value)} />
            </Field>
            <Field id="notification-schedules" label="Only these schedules" hint="One name per line; empty for any run.">
              <Textarea
                id="notification-schedules"
                className="font-mono"
                value={form.schedules}
                onChange={(e) => set("schedules", e.target.value)}
              />
            </Field>
          </div>
          {webhook ? <WebhookAdvanced form={form} set={set} /> : <EmailAdvanced form={form} set={set} />}
          <Field id="notification-timeout" label="Timeout" hint={webhook ? "E.g. 30s; default 10s." : "Per step with the server, e.g. 30s; default 60s."}>
            <Input id="notification-timeout" value={form.timeout} onChange={(e) => set("timeout", e.target.value)} />
          </Field>
        </CollapsibleContent>
      </Collapsible>
      {problem ? (
        <p role="alert" className="text-destructive text-sm">
          {problem}
        </p>
      ) : null}
      {tested ? (
        <p role="status" className={tested.ok ? "text-sm" : "text-destructive text-sm"}>
          {tested.text}
        </p>
      ) : null}
      <DialogFooter>
        <Button type="button" variant="outline" disabled={busy} onClick={() => void test()}>
          Send test
        </Button>
        <Button type="submit" disabled={busy}>
          Save
        </Button>
      </DialogFooter>
    </form>
  );
}

/** Props of the channel-specific "Advanced" fields. */
type PartProps = {
  form: NotificationForm;
  set: <K extends keyof NotificationForm>(key: K, value: NotificationForm[K]) => void;
};

/** A webhook's optional headers and custom body. */
function WebhookAdvanced({ form, set }: PartProps) {
  return (
    <>
      <Field id="notification-headers" label="Headers" hint="One Name: value per line; values may use ${secret:NAME}.">
        <Textarea id="notification-headers" className="font-mono" value={form.headers} onChange={(e) => set("headers", e.target.value)} />
      </Field>
      <Field id="notification-body" label="Body" hint="A JSON object sent instead of the format; strings may use ${run.name}, ${run.status}...">
        <Textarea id="notification-body" className="font-mono" value={form.body} onChange={(e) => set("body", e.target.value)} />
      </Field>
    </>
  );
}

/** An email's optional login, security and texts. */
function EmailAdvanced({ form, set }: PartProps) {
  return (
    <>
      <div className="grid gap-4 sm:grid-cols-2">
        <Field id="notification-security" label="Security">
          <NativeSelect
            id="notification-security"
            className="w-full"
            value={form.security}
            onChange={(e) => set("security", e.target.value as NotificationForm["security"])}
          >
            <NativeSelectOption value="starttls">STARTTLS</NativeSelectOption>
            <NativeSelectOption value="tls">TLS</NativeSelectOption>
            <NativeSelectOption value="none">None</NativeSelectOption>
          </NativeSelect>
        </Field>
        <Field id="notification-port" label="Port" hint="Empty for the security's usual port.">
          <Input id="notification-port" inputMode="numeric" value={form.port} onChange={(e) => set("port", e.target.value)} />
        </Field>
        <Field id="notification-user" label="User">
          <Input id="notification-user" value={form.user} onChange={(e) => set("user", e.target.value)} />
        </Field>
        <Field id="notification-password" label="Password" hint="As ${secret:NAME}.">
          <Input id="notification-password" className="font-mono" value={form.password} onChange={(e) => set("password", e.target.value)} />
        </Field>
      </div>
      <Field id="notification-subject" label="Subject" hint="Empty for [smeltd] <name> <status>.">
        <Input id="notification-subject" value={form.subject} onChange={(e) => set("subject", e.target.value)} />
      </Field>
      <Field id="notification-message" label="Message" hint="Empty for a summary of the run.">
        <Textarea id="notification-message" value={form.message} onChange={(e) => set("message", e.target.value)} />
      </Field>
    </>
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
