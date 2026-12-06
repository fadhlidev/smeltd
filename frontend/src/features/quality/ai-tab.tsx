"use client";

/**
 * AI Assist tab: generate pipeline YAML from natural language, explain run or
 * validation errors, and suggest source-to-target column mappings.
 */
import { useState, type FormEvent } from "react";

import { useMutation } from "@tanstack/react-query";
import { Sparkles } from "lucide-react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Textarea } from "@/components/ui/textarea";
import { errorMessage } from "@/lib/smeltd/http";

import { aiExplainError, aiGeneratePipeline, aiSuggestMapping } from "./api";

/** Interactive AI Assist tools panel. */
export function AiTab() {
  const [prompt, setPrompt] = useState("");
  const [errText, setErrText] = useState("");
  const [sourceCols, setSourceCols] = useState("");
  const [targetCols, setTargetCols] = useState("");

  const generate = useMutation({
    mutationFn: aiGeneratePipeline,
    onError: (err) => toast.error(errorMessage(err)),
  });

  const explain = useMutation({
    mutationFn: aiExplainError,
    onError: (err) => toast.error(errorMessage(err)),
  });

  const suggest = useMutation({
    mutationFn: ({ src, dst }: { src: string[]; dst: string[] }) => aiSuggestMapping(src, dst),
    onError: (err) => toast.error(errorMessage(err)),
  });

  /** Requests a generated pipeline YAML. */
  function handleGenerate(e: FormEvent) {
    e.preventDefault();
    generate.mutate(prompt.trim());
  }

  /** Requests an error explanation and fixes. */
  function handleExplain(e: FormEvent) {
    e.preventDefault();
    explain.mutate(errText.trim());
  }

  /** Requests column mapping suggestions. */
  function handleSuggest(e: FormEvent) {
    e.preventDefault();
    const src = sourceCols
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    const dst = targetCols
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    suggest.mutate({ src, dst });
  }

  return (
    <div className="grid gap-6 lg:grid-cols-3">
      <section aria-label="Generate pipeline" className="flex flex-col gap-3 rounded-lg border bg-card p-4">
        <div className="flex items-center gap-2 text-sm font-medium">
          <Sparkles className="size-4" aria-hidden="true" />
          <h2>Generate pipeline</h2>
        </div>
        <form onSubmit={handleGenerate} className="flex flex-col gap-3">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="ai-prompt">Description</Label>
            <Textarea
              id="ai-prompt"
              rows={3}
              value={prompt}
              onChange={(e) => setPrompt(e.target.value)}
              placeholder="Read CSV, filter active rows, write Parquet"
              required
            />
          </div>
          <Button type="submit" disabled={generate.isPending}>
            Generate
          </Button>
        </form>
        {generate.data && (
          <div className="flex flex-col gap-2">
            <div className="flex items-center gap-2">
              <Badge variant={generate.data.valid ? "default" : "destructive"}>
                {generate.data.valid ? "Valid YAML" : "Needs review"}
              </Badge>
              <Badge variant="outline">{generate.data.provider}</Badge>
            </div>
            <pre className="max-h-56 overflow-auto rounded border bg-muted p-2 text-xs">
              {generate.data.yaml}
            </pre>
          </div>
        )}
      </section>

      <section aria-label="Explain error" className="flex flex-col gap-3 rounded-lg border bg-card p-4">
        <h2 className="text-sm font-medium">Explain error</h2>
        <form onSubmit={handleExplain} className="flex flex-col gap-3">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="ai-error">Error message</Label>
            <Textarea
              id="ai-error"
              rows={3}
              value={errText}
              onChange={(e) => setErrText(e.target.value)}
              placeholder="Paste run or validation error"
              required
            />
          </div>
          <Button type="submit" variant="secondary" disabled={explain.isPending}>
            Explain
          </Button>
        </form>
        {explain.data && (
          <div className="flex flex-col gap-2 text-xs">
            <p>{explain.data.explanation}</p>
            <ul className="list-disc space-y-1 pl-4 text-muted-foreground">
              {explain.data.suggested_fixes.map((fix) => (
                <li key={fix}>{fix}</li>
              ))}
            </ul>
          </div>
        )}
      </section>

      <section aria-label="Suggest mapping" className="flex flex-col gap-3 rounded-lg border bg-card p-4">
        <h2 className="text-sm font-medium">Column mapping</h2>
        <form onSubmit={handleSuggest} className="flex flex-col gap-3">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="ai-src-cols">Source columns</Label>
            <Input
              id="ai-src-cols"
              value={sourceCols}
              onChange={(e) => setSourceCols(e.target.value)}
              placeholder="cust_id, full_name"
              required
            />
          </div>
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="ai-dst-cols">Target columns</Label>
            <Input
              id="ai-dst-cols"
              value={targetCols}
              onChange={(e) => setTargetCols(e.target.value)}
              placeholder="custId, FullName"
              required
            />
          </div>
          <Button type="submit" variant="secondary" disabled={suggest.isPending}>
            Suggest
          </Button>
        </form>
        {suggest.data && (
          <ul className="space-y-1 text-xs">
            {suggest.data.mappings.map((m) => (
              <li key={`${m.source}->${m.target}`} className="flex items-center justify-between">
                <span>
                  {m.source} → {m.target}
                </span>
                <Badge variant="outline" className="tabular-nums">
                  {Math.round(m.confidence * 100)}%
                </Badge>
              </li>
            ))}
          </ul>
        )}
      </section>
    </div>
  );
}
