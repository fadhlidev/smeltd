"use client";

import { useMemo } from "react";

import { YamlEditor } from "@/components/code";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { DefinitionPreview } from "@/features/canvas";

import type { ImportedFile, ImportEntry } from "./api";
import { ReportList } from "./report-list";
import { entriesFor, stepBadges } from "./report";

/**
 * One produced file, to look at before writing it: a definition as its
 * graph (placeholders and problems badged on their steps) or as YAML, and
 * the report lines about its source. A connection file has no graph.
 */
export function FilePreview({ file, report }: { file: ImportedFile; report: readonly ImportEntry[] }) {
  const badges = useMemo(() => stepBadges(file, report), [file, report]);
  const entries = useMemo(() => entriesFor(file, report), [file, report]);
  const problems = useMemo(
    () =>
      file.issues.map((d) => ({
        line: d.location?.line ?? null,
        column: d.location?.column ?? null,
        severity: d.severity,
        message: d.detail ? `${d.summary}\n${d.detail}` : d.summary,
      })),
    [file.issues],
  );
  const graph = file.kind !== "connection";
  return (
    <Tabs key={file.path} defaultValue={graph ? "canvas" : "yaml"} className="flex min-h-0 flex-1 flex-col">
      <TabsList>
        {graph && <TabsTrigger value="canvas">Canvas</TabsTrigger>}
        <TabsTrigger value="yaml">YAML</TabsTrigger>
        <TabsTrigger value="report">Report ({entries.length})</TabsTrigger>
      </TabsList>
      {graph && (
        <TabsContent value="canvas" className="min-h-0 flex-1 rounded-md border">
          <DefinitionPreview content={file.content} label={`Preview of ${file.path}`} problems={badges} />
        </TabsContent>
      )}
      <TabsContent value="yaml" className="min-h-0 flex-1 overflow-auto rounded-md border">
        <YamlEditor value={file.content} label={`YAML of ${file.path}`} problems={problems} readOnly />
      </TabsContent>
      <TabsContent value="report" className="min-h-0 flex-1 overflow-auto">
        <ReportList entries={entries} />
      </TabsContent>
    </Tabs>
  );
}
