"use client";

/**
 * Dialog for installing or upgrading a WASM plugin by uploading a `.wasm`/`.wat`
 * binary or pasting base64 content.
 */
import { useState, type FormEvent } from "react";

import { useMutation, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";

import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { NativeSelect } from "@/components/ui/native-select";
import { Textarea } from "@/components/ui/textarea";
import { errorMessage } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { installPlugin } from "./api";

/** Props for {@link InstallPluginDialog}. */
export interface InstallPluginDialogProps {
  /** Whether the dialog is open. */
  open: boolean;
  /** Called when the dialog should open or close. */
  onOpenChange: (open: boolean) => void;
}

/** Modal form to install or upgrade a WASM plugin. */
export function InstallPluginDialog({ open, onOpenChange }: InstallPluginDialogProps) {
  const qc = useQueryClient();
  const [id, setId] = useState("");
  const [name, setName] = useState("");
  const [version, setVersion] = useState("1.0.0");
  const [kind, setKind] = useState<"node" | "task">("node");
  const [description, setDescription] = useState("");
  const [wasmBase64, setWasmBase64] = useState("");

  const mutation = useMutation({
    mutationFn: installPlugin,
    onSuccess: (installed) => {
      void qc.invalidateQueries({ queryKey: smeltdKeys.plugins() });
      toast.success(`Installed ${installed.name} v${installed.version}`);
      setId("");
      setName("");
      setVersion("1.0.0");
      setDescription("");
      setWasmBase64("");
      onOpenChange(false);
    },
    onError: (err) => {
      toast.error(errorMessage(err));
    },
  });

  /** Submits the install request to `POST /plugins/install`. */
  function handleSubmit(e: FormEvent) {
    e.preventDefault();
    mutation.mutate({
      id: id.trim(),
      name: name.trim(),
      version: version.trim(),
      kind,
      description: description.trim(),
      wasm_base64: wasmBase64.trim(),
    });
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Install plugin</DialogTitle>
        </DialogHeader>
        <form onSubmit={handleSubmit} className="flex flex-col gap-3">
          <div className="grid gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="plugin-id">ID</Label>
              <Input
                id="plugin-id"
                value={id}
                onChange={(e) => setId(e.target.value)}
                placeholder="acme-mask"
                required
              />
            </div>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="plugin-version">Version</Label>
              <Input
                id="plugin-version"
                value={version}
                onChange={(e) => setVersion(e.target.value)}
                placeholder="1.0.0"
                required
              />
            </div>
          </div>

          <div className="grid gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="plugin-name">Name</Label>
              <Input
                id="plugin-name"
                value={name}
                onChange={(e) => setName(e.target.value)}
                placeholder="Acme Mask"
                required
              />
            </div>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="plugin-kind">Kind</Label>
              <NativeSelect
                id="plugin-kind"
                value={kind}
                onChange={(e) => setKind(e.target.value === "task" ? "task" : "node")}
              >
                <option value="node">Node</option>
                <option value="task">Task</option>
              </NativeSelect>
            </div>
          </div>

          <div className="flex flex-col gap-1.5">
            <Label htmlFor="plugin-desc">Description</Label>
            <Input
              id="plugin-desc"
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              placeholder="Optional summary"
            />
          </div>

          <div className="flex flex-col gap-1.5">
            <Label htmlFor="plugin-wasm">WASM (base64)</Label>
            <Textarea
              id="plugin-wasm"
              rows={3}
              value={wasmBase64}
              onChange={(e) => setWasmBase64(e.target.value)}
              placeholder="Base64-encoded .wasm or .wat"
              required
            />
          </div>

          <DialogFooter>
            <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
              Cancel
            </Button>
            <Button type="submit" disabled={mutation.isPending}>
              Install
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
