"use client";

/**
 * Reusable Data Quality Rules & Reports tab: create/delete reusable assertions,
 * evaluate them against a pipeline, and inspect pass/fail reports.
 */
import { useState, type FormEvent } from "react";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Play, ShieldCheck, Trash2 } from "lucide-react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Empty, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { NativeSelect } from "@/components/ui/native-select";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { errorMessage } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import {
  deleteQualityRule,
  evaluateQuality,
  qualityReportsQuery,
  qualityRulesQuery,
  saveQualityRule,
  type QualityRule,
} from "./api";

/** Manages reusable data quality rules and displays evaluation reports. */
export function RulesTab() {
  const qc = useQueryClient();
  const rules = useQuery(qualityRulesQuery());
  const reports = useQuery(qualityReportsQuery());

  const [id, setId] = useState("");
  const [name, setName] = useState("");
  const [kind, setKind] = useState<QualityRule["kind"]>("not_null");
  const [column, setColumn] = useState("");
  const [value, setValue] = useState("");
  const [evalPipeline, setEvalPipeline] = useState("");

  const addRule = useMutation({
    mutationFn: saveQualityRule,
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: smeltdKeys.qualityRules() });
      toast.success("Rule saved");
      setId("");
      setName("");
      setColumn("");
      setValue("");
    },
    onError: (err) => toast.error(errorMessage(err)),
  });

  const removeRule = useMutation({
    mutationFn: deleteQualityRule,
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: smeltdKeys.qualityRules() });
      toast.success("Rule deleted");
    },
    onError: (err) => toast.error(errorMessage(err)),
  });

  const evaluate = useMutation({
    mutationFn: evaluateQuality,
    onSuccess: (rep) => {
      void qc.invalidateQueries({ queryKey: smeltdKeys.qualityReports() });
      toast[rep.passed ? "success" : "error"](
        rep.passed
          ? `Passed (${rep.passed_rules} rules)`
          : `Failed (${rep.failed_rules} rule(s))`,
      );
    },
    onError: (err) => toast.error(errorMessage(err)),
  });

  /** Saves a new reusable data quality rule. */
  function handleCreateRule(e: FormEvent) {
    e.preventDefault();
    let parsedValue: unknown = null;
    if (value.trim()) {
      try {
        parsedValue = JSON.parse(value.trim());
      } catch {
        parsedValue = value.trim();
      }
    }
    addRule.mutate({
      id: id.trim(),
      name: name.trim(),
      kind,
      column: column.trim() || null,
      value: parsedValue as QualityRule["value"],
      description: "",
    });
  }

  /** Evaluates all saved rules against `evalPipeline`. */
  function handleEvaluate(e: FormEvent) {
    e.preventDefault();
    evaluate.mutate({
      pipeline_path: evalPipeline.trim(),
      rule_ids: [],
    });
  }

  return (
    <div className="flex flex-col gap-6">
      <form
        onSubmit={handleCreateRule}
        className="grid gap-3 rounded-lg border bg-card p-4 sm:grid-cols-2 lg:grid-cols-6"
      >
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="rule-id">ID</Label>
          <Input
            id="rule-id"
            value={id}
            onChange={(e) => setId(e.target.value)}
            placeholder="email-not-null"
            required
          />
        </div>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="rule-name">Name</Label>
          <Input
            id="rule-name"
            value={name}
            onChange={(e) => setName(e.target.value)}
            placeholder="Email required"
            required
          />
        </div>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="rule-kind">Check</Label>
          <NativeSelect
            id="rule-kind"
            value={kind}
            onChange={(e) => setKind(e.target.value as QualityRule["kind"])}
          >
            <option value="not_null">Not null</option>
            <option value="unique">Unique</option>
            <option value="min_value">Min value</option>
            <option value="max_value">Max value</option>
            <option value="regex_match">Regex match</option>
            <option value="allowed_values">Allowed values</option>
            <option value="row_count_min">Row count min</option>
            <option value="row_count_max">Row count max</option>
          </NativeSelect>
        </div>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="rule-col">Column</Label>
          <Input
            id="rule-col"
            value={column}
            onChange={(e) => setColumn(e.target.value)}
            placeholder="email"
          />
        </div>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="rule-val">Value</Label>
          <Input
            id="rule-val"
            value={value}
            onChange={(e) => setValue(e.target.value)}
            placeholder="Optional"
          />
        </div>
        <div className="flex items-end">
          <Button type="submit" className="w-full" disabled={addRule.isPending}>
            Add rule
          </Button>
        </div>
      </form>

      <section aria-label="Quality rules" className="rounded-lg border bg-card p-4">
        <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
          <h2 className="text-sm font-medium">Reusable rules</h2>
          <form onSubmit={handleEvaluate} className="flex items-center gap-2">
            <Input
              aria-label="Evaluate pipeline"
              value={evalPipeline}
              onChange={(e) => setEvalPipeline(e.target.value)}
              placeholder="orders.pipeline.yaml"
              className="w-52"
              required
            />
            <Button type="submit" size="sm" variant="secondary" disabled={evaluate.isPending}>
              <Play className="size-3.5" />
              Evaluate
            </Button>
          </form>
        </div>

        {rules.data && rules.data.length > 0 ? (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Rule</TableHead>
                <TableHead>Check</TableHead>
                <TableHead>Column</TableHead>
                <TableHead className="text-right">Delete</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {rules.data.map((rule) => (
                <TableRow key={rule.id}>
                  <TableCell className="font-medium">{rule.name}</TableCell>
                  <TableCell>
                    <Badge variant="outline">{rule.kind}</Badge>
                  </TableCell>
                  <TableCell className="text-xs text-muted-foreground">
                    {rule.column ?? "—"}
                  </TableCell>
                  <TableCell className="text-right">
                    <Button
                      type="button"
                      size="icon"
                      variant="ghost"
                      aria-label={`Delete ${rule.name}`}
                      onClick={() => removeRule.mutate(rule.id)}
                    >
                      <Trash2 className="size-4" />
                    </Button>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        ) : (
          <Empty className="py-6">
            <EmptyHeader>
              <EmptyMedia variant="icon">
                <ShieldCheck />
              </EmptyMedia>
              <EmptyTitle>No rules yet</EmptyTitle>
            </EmptyHeader>
          </Empty>
        )}
      </section>

      <section aria-label="Evaluation reports" className="rounded-lg border bg-card p-4">
        <h2 className="mb-3 text-sm font-medium">Recent reports</h2>
        {reports.data && reports.data.length > 0 ? (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Pipeline</TableHead>
                <TableHead>Status</TableHead>
                <TableHead>Passed / Failed</TableHead>
                <TableHead>Rows</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {reports.data.map((rep) => (
                <TableRow key={rep.id}>
                  <TableCell className="font-medium">{rep.pipeline_path ?? rep.node}</TableCell>
                  <TableCell>
                    <Badge variant={rep.passed ? "default" : "destructive"}>
                      {rep.passed ? "Passed" : "Failed"}
                    </Badge>
                  </TableCell>
                  <TableCell className="tabular-nums">
                    {rep.passed_rules} / {rep.failed_rules}
                  </TableCell>
                  <TableCell className="tabular-nums">{rep.total_rows}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        ) : (
          <Empty className="py-4">
            <EmptyHeader>
              <EmptyTitle>No reports yet</EmptyTitle>
            </EmptyHeader>
          </Empty>
        )}
      </section>
    </div>
  );
}
