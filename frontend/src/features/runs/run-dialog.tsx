"use client";

import { useQuery } from "@tanstack/react-query";
import { type FormEvent, useState } from "react";

import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { NativeSelect, NativeSelectOption } from "@/components/ui/native-select";

import { environmentsQuery } from "./api";
import { type DeclaredParam, missingParams } from "./params";
import type { RunSettings } from "./run-store";

/** Props of {@link RunDialog}. */
export type RunDialogProps = {
  open: boolean;
  onClose: () => void;
  /** Parameters the definition declares. */
  params: DeclaredParam[];
  /** The choices to start from (the last ones for this file). */
  initial: RunSettings;
  /** Runs with the chosen settings. */
  onRun: (settings: RunSettings) => void;
};

/**
 * Picks the environment and fills the parameters, then runs. Required
 * parameters without a default must be filled before Run is enabled.
 */
export function RunDialog({ open, onClose, params, initial, onRun }: RunDialogProps) {
  return (
    <Dialog open={open} onOpenChange={(o) => !o && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Run</DialogTitle>
          <DialogDescription>Environment and parameter values for this run.</DialogDescription>
        </DialogHeader>
        {open && <SettingsForm params={params} initial={initial} onRun={onRun} />}
      </DialogContent>
    </Dialog>
  );
}

/** The form inside the dialog; mounted per opening so it starts from `initial`. */
function SettingsForm({ params, initial, onRun }: Pick<RunDialogProps, "params" | "initial" | "onRun">) {
  const [env, setEnv] = useState(initial.env ?? "");
  const [values, setValues] = useState<Record<string, string>>(initial.params);
  const envs = useQuery(environmentsQuery);
  const missing = missingParams(params, values);
  // The chosen one stays listed even if its file is gone: the run then says so.
  const names = [...new Set([...(envs.data ?? []), ...(env ? [env] : [])])];

  /** Hands the choices over. */
  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (missing.length === 0) onRun({ env: env || null, params: values });
  };

  return (
    <form onSubmit={submit} className="flex flex-col gap-4">
      <div className="flex flex-col gap-1.5">
        <Label htmlFor="run-env">Environment</Label>
        <NativeSelect id="run-env" className="w-full" value={env} onChange={(e) => setEnv(e.target.value)}>
          <NativeSelectOption value="">None</NativeSelectOption>
          {names.map((name) => (
            <NativeSelectOption key={name} value={name}>
              {name}
            </NativeSelectOption>
          ))}
        </NativeSelect>
      </div>
      {params.map((p) => (
        <ParamField
          key={p.name}
          param={p}
          value={values[p.name] ?? ""}
          onChange={(v) => setValues((old) => ({ ...old, [p.name]: v }))}
        />
      ))}
      <DialogFooter>
        <Button type="submit" disabled={missing.length > 0} title={missing.length > 0 ? `Fill ${missing.join(", ")}` : undefined}>
          Run
        </Button>
      </DialogFooter>
    </form>
  );
}

/** One parameter's input: its name and type, the default as placeholder, and its description. */
function ParamField({ param, value, onChange }: { param: DeclaredParam; value: string; onChange: (v: string) => void }) {
  const id = `run-param-${param.name}`;
  const required = param.required && param.default === null;
  return (
    <div className="flex flex-col gap-1.5">
      <Label htmlFor={id}>
        {param.name}
        <span className="text-muted-foreground text-xs font-normal">{required ? `${param.type}, required` : param.type}</span>
      </Label>
      <Input
        id={id}
        value={value}
        placeholder={param.default ?? undefined}
        required={required}
        onChange={(e) => onChange(e.target.value)}
      />
      {param.description ? <p className="text-muted-foreground text-xs">{param.description}</p> : null}
    </div>
  );
}
