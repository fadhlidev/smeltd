"use client";

import { CircleAlert, CircleCheck, Info, KeyRound, TriangleAlert } from "lucide-react";

import { Badge } from "@/components/ui/badge";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";

import type { ImportEntry } from "./api";
import { byWeight, secretNames } from "./report";

/** Icon per report level. */
const ICON = { error: CircleAlert, warning: TriangleAlert, info: Info } as const;

/** Text colour per report level, from the theme tokens. */
const TONE = { error: "text-destructive", warning: "text-amber-600 dark:text-amber-400", info: "text-muted-foreground" } as const;

/**
 * The import report: the secrets the files expect first (they have to be
 * stored before a run), then every entry, heaviest first. An entry's
 * technical detail opens on click.
 */
export function ReportList({ entries }: { entries: readonly ImportEntry[] }) {
  const secrets = secretNames(entries);
  if (entries.length === 0) {
    return (
      <p className="flex items-center gap-2 p-3 text-sm text-muted-foreground">
        <CircleCheck className="size-4" aria-hidden /> Nothing to report
      </p>
    );
  }
  return (
    <div className="flex flex-col gap-2">
      {secrets.length > 0 && (
        <div role="note" aria-label="Secrets to store" className="flex flex-wrap items-center gap-1.5 rounded-md border p-2 text-sm">
          <KeyRound className="size-4" aria-hidden />
          <span>Store before running:</span>
          {secrets.map((s) => (
            <Badge key={s} variant="outline" className="font-mono">
              {s}
            </Badge>
          ))}
        </div>
      )}
      <ul aria-label="Import report" className="flex flex-col divide-y text-sm">
        {byWeight(entries).map((e, i) => (
          <ReportRow key={i} entry={e} />
        ))}
      </ul>
    </div>
  );
}

/** One report line: level icon, where it is about, the message, and the detail on demand. */
function ReportRow({ entry }: { entry: ImportEntry }) {
  const Icon = ICON[entry.level];
  const where = entry.step ? `${entry.source} · ${entry.step}` : entry.source;
  const line = (
    <span className="flex items-start gap-2">
      <Icon className={`mt-0.5 size-4 flex-none ${TONE[entry.level]}`} aria-label={entry.level} />
      <span className="flex flex-col">
        <span>{entry.message}</span>
        <span className="text-xs text-muted-foreground">{where}</span>
      </span>
    </span>
  );
  if (!entry.detail) return <li className="py-1.5">{line}</li>;
  return (
    <li className="py-1.5">
      <Collapsible>
        <CollapsibleTrigger className="w-full text-left">{line}</CollapsibleTrigger>
        <CollapsibleContent>
          <pre className="mt-1 ml-6 overflow-x-auto rounded bg-muted p-2 font-mono text-xs whitespace-pre-wrap">{entry.detail}</pre>
        </CollapsibleContent>
      </Collapsible>
    </li>
  );
}
