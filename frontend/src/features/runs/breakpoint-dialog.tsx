"use client";

import { type FormEvent, useState } from "react";

import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { NativeSelect, NativeSelectOption } from "@/components/ui/native-select";

import { BREAK_OPS, type BreakOp, OP_WORDS, readBreakpoint, takesNoValue, valueText } from "./breakpoints";
import { useRunStore } from "./run-store";

/** Props of {@link BreakpointDialog}. */
export type BreakpointDialogProps = {
  /** File whose runs get the breakpoint. */
  path: string;
  /** Step being edited; `null` keeps the dialog closed. */
  step: string | null;
  onClose: () => void;
};

/**
 * Sets the breakpoint of `step` in `path`'s runs: the run pauses when the
 * step is about to send a record whose field passes the test. Opens on the
 * step's current breakpoint, which it can also remove.
 */
export function BreakpointDialog({ path, step, onClose }: BreakpointDialogProps) {
  return (
    <Dialog open={step !== null} onOpenChange={(o) => !o && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Breakpoint{step ? ` on ${step}` : ""}</DialogTitle>
          <DialogDescription>Runs pause when this step is about to send a matching record.</DialogDescription>
        </DialogHeader>
        {step !== null && <BreakpointForm path={path} step={step} onDone={onClose} />}
      </DialogContent>
    </Dialog>
  );
}

/** The form inside the dialog; mounted per opening so it starts from the current breakpoint. */
function BreakpointForm({ path, step, onDone }: { path: string; step: string; onDone: () => void }) {
  const current = useRunStore((s) => s.breakpoints[path]?.[step]);
  const [field, setField] = useState(current?.condition.field ?? "");
  const [op, setOp] = useState<BreakOp>(current?.condition.op ?? "eq");
  const [value, setValue] = useState(current ? valueText(current) : "");
  const bp = readBreakpoint(step, field, op, value);

  /** Keeps the breakpoint and closes. */
  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (!bp) return;
    useRunStore.getState().setBreakpoint(path, bp);
    onDone();
  };
  /** Removes the step's breakpoint and closes. */
  const remove = () => {
    useRunStore.getState().clearBreakpoint(path, step);
    onDone();
  };

  return (
    <form onSubmit={submit} className="flex flex-col gap-4">
      <div className="flex flex-col gap-1.5">
        <Label htmlFor="bp-field">Field</Label>
        <Input id="bp-field" value={field} placeholder="age" required onChange={(e) => setField(e.target.value)} />
      </div>
      <div className="flex flex-col gap-1.5">
        <Label htmlFor="bp-op">Test</Label>
        <NativeSelect id="bp-op" className="w-full" value={op} onChange={(e) => setOp(e.target.value as BreakOp)}>
          {BREAK_OPS.map((o) => (
            <NativeSelectOption key={o} value={o}>
              {OP_WORDS[o]}
            </NativeSelectOption>
          ))}
        </NativeSelect>
      </div>
      {!takesNoValue(op) && (
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="bp-value">Value</Label>
          <Input
            id="bp-value"
            value={value}
            placeholder={op === "in" ? "a, b, c" : "100"}
            onChange={(e) => setValue(e.target.value)}
          />
        </div>
      )}
      <DialogFooter>
        {current && (
          <Button type="button" variant="outline" onClick={remove}>
            Remove
          </Button>
        )}
        <Button type="submit" disabled={!bp}>
          Set breakpoint
        </Button>
      </DialogFooter>
    </form>
  );
}
