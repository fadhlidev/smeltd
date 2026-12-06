"use client";

/**
 * Data Profiling tab: samples a pipeline node and displays per-column
 * statistics (null rate, distinct count, min/max, mean/stddev, top values).
 */
import { useState, type FormEvent } from "react";

import { useMutation } from "@tanstack/react-query";
import { BarChart3 } from "lucide-react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Empty, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { errorMessage } from "@/lib/smeltd/http";

import { runProfile } from "./api";

/** Interactive column profiler for any project pipeline node. */
export function ProfileTab() {
  const [pipelinePath, setPipelinePath] = useState("");
  const [node, setNode] = useState("");

  const profile = useMutation({
    mutationFn: runProfile,
    onError: (err) => toast.error(errorMessage(err)),
  });

  /** Runs `POST /quality/profile` for the entered pipeline and optional node. */
  function handleSubmit(e: FormEvent) {
    e.preventDefault();
    profile.mutate({
      pipeline_path: pipelinePath.trim(),
      node: node.trim() || null,
    });
  }

  return (
    <div className="flex flex-col gap-4">
      <form
        onSubmit={handleSubmit}
        className="flex flex-wrap items-end gap-3 rounded-lg border bg-card p-4"
      >
        <div className="flex min-w-56 flex-1 flex-col gap-1.5">
          <Label htmlFor="profile-pipeline">Pipeline</Label>
          <Input
            id="profile-pipeline"
            value={pipelinePath}
            onChange={(e) => setPipelinePath(e.target.value)}
            placeholder="orders.pipeline.yaml"
            required
          />
        </div>
        <div className="flex w-44 flex-col gap-1.5">
          <Label htmlFor="profile-node">Node</Label>
          <Input
            id="profile-node"
            value={node}
            onChange={(e) => setNode(e.target.value)}
            placeholder="Last node"
          />
        </div>
        <Button type="submit" disabled={profile.isPending}>
          Profile
        </Button>
      </form>

      {profile.data ? (
        <section aria-label="Column statistics" className="rounded-lg border bg-card p-4">
          <div className="mb-3 flex items-center justify-between">
            <h2 className="text-sm font-medium">{profile.data.node}</h2>
            <span className="text-xs text-muted-foreground tabular-nums">
              {profile.data.row_count} rows · {profile.data.column_count} columns
            </span>
          </div>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Column</TableHead>
                <TableHead>Type</TableHead>
                <TableHead>Nulls</TableHead>
                <TableHead>Distinct</TableHead>
                <TableHead>Min / Max</TableHead>
                <TableHead>Mean</TableHead>
                <TableHead>Top values</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {profile.data.columns.map((col) => (
                <TableRow key={col.name}>
                  <TableCell className="font-medium">{col.name}</TableCell>
                  <TableCell>
                    <Badge variant="outline">{col.data_type}</Badge>
                  </TableCell>
                  <TableCell className="tabular-nums">
                    <Badge variant={col.null_count > 0 ? "destructive" : "secondary"}>
                      {col.null_rate}%
                    </Badge>
                  </TableCell>
                  <TableCell className="tabular-nums">{col.distinct_count}</TableCell>
                  <TableCell className="text-xs text-muted-foreground tabular-nums">
                    {col.min ?? "—"} / {col.max ?? "—"}
                  </TableCell>
                  <TableCell className="text-xs tabular-nums">
                    {col.mean !== undefined && col.mean !== null ? col.mean : "—"}
                  </TableCell>
                  <TableCell className="text-xs text-muted-foreground">
                    {col.top_values
                      .slice(0, 3)
                      .map((t) => `${t.value} (${t.count})`)
                      .join(", ") || "—"}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </section>
      ) : (
        <Empty className="rounded-lg border bg-card py-10">
          <EmptyHeader>
            <EmptyMedia variant="icon">
              <BarChart3 />
            </EmptyMedia>
            <EmptyTitle>No profile yet</EmptyTitle>
          </EmptyHeader>
        </Empty>
      )}
    </div>
  );
}
