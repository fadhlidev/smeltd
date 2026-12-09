"use client";

import { useQuery } from "@tanstack/react-query";
import { ChevronDown, ChevronRight, Search } from "lucide-react";
import { useState } from "react";

import { InputGroup, InputGroupAddon, InputGroupInput } from "@/components/ui/input-group";
import { Skeleton } from "@/components/ui/skeleton";
import { errorMessage } from "@/lib/smeltd/http";

import { catalogQuery, groupCatalog, stepDisplayName } from "./catalog";
import type { GraphKind } from "./graph";
import { StepIcon } from "./step-node";

/** Drag data type carrying a step type from the palette to the canvas. */
export const STEP_MIME = "application/x-smeltd-step";

/**
 * The step types a `kind` definition can use, grouped by collapsible category
 * and searchable. Drag one onto the canvas to place it there, or click it (or
 * press Enter) to add it in the middle of the view.
 */
export function Palette({ kind, onPick }: { kind: GraphKind; onPick: (type: string) => void }) {
  const { data, error, isPending } = useQuery(catalogQuery(kind));
  const [search, setSearch] = useState("");
  const noun = kind === "Pipeline" ? "nodes" : "tasks";
  return (
    <nav aria-label={`Palette of ${noun}`} className="flex h-full min-h-0 flex-1 flex-col gap-2 p-2">
      <InputGroup className="shrink-0">
        <InputGroupAddon>
          <Search />
        </InputGroupAddon>
        <InputGroupInput
          type="search"
          aria-label={`Search ${noun}`}
          placeholder={`Search ${noun}…`}
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
      </InputGroup>
      {isPending ? (
        <div role="status" aria-label={`Loading ${noun}`} className="flex flex-col gap-2">
          <Skeleton className="h-4 w-2/3" />
          <Skeleton className="h-4 w-1/2" />
        </div>
      ) : error ? (
        <p role="alert" className="text-sm text-destructive">
          {errorMessage(error)}
        </p>
      ) : (
        <PaletteGroups groups={groupCatalog(data, search)} searching={search.trim().length > 0} noun={noun} onPick={onPick} />
      )}
    </nav>
  );
}

/** The matching types by collapsible category, or a hint when none match. */
function PaletteGroups({
  groups,
  searching,
  noun,
  onPick,
}: {
  groups: ReturnType<typeof groupCatalog>;
  searching: boolean;
  noun: string;
  onPick: (type: string) => void;
}) {
  const [collapsed, setCollapsed] = useState<Record<string, boolean>>({});
  if (groups.length === 0) return <p className="px-1 text-sm text-muted-foreground">No {noun} match.</p>;

  /** Toggles collapsed state of category `label`. */
  const toggle = (label: string) => setCollapsed((prev) => ({ ...prev, [label]: !prev[label] }));

  return (
    <div className="flex min-h-0 flex-1 flex-col gap-2 overflow-y-auto pr-0.5">
      {groups.map((g) => {
        const isOpen = searching || !collapsed[g.label];
        return (
          <section key={g.label} aria-label={g.label}>
            <button
              type="button"
              onClick={() => toggle(g.label)}
              aria-expanded={isOpen}
              className="flex w-full items-center gap-1 rounded-sm px-1 py-1 text-left text-xs font-medium text-muted-foreground uppercase hover:bg-accent/50"
            >
              {isOpen ? <ChevronDown className="size-3.5 shrink-0" /> : <ChevronRight className="size-3.5 shrink-0" />}
              <span className="truncate">{g.label}</span>
              <span className="ml-auto font-mono text-[10px] opacity-70">{g.entries.length}</span>
            </button>
            {isOpen && (
              <ul className="mt-0.5 flex flex-col gap-0.5">
                {g.entries.map((e) => {
                  const label = stepDisplayName(e.type);
                  return (
                    <li key={e.type}>
                      <button
                        type="button"
                        draggable
                        title={`${label} (${e.type}) — ${e.summary}`}
                        onDragStart={(ev) => {
                          ev.dataTransfer.setData(STEP_MIME, e.type);
                          ev.dataTransfer.effectAllowed = "copy";
                        }}
                        onClick={() => onPick(e.type)}
                        className="flex w-full cursor-grab items-center gap-2 rounded-sm px-1.5 py-1 text-left text-xs hover:bg-accent hover:text-accent-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                      >
                        <StepIcon name={e.icon} className="size-3.5 shrink-0 text-muted-foreground" />
                        <span className="truncate">{label}</span>
                      </button>
                    </li>
                  );
                })}
              </ul>
            )}
          </section>
        );
      })}
    </div>
  );
}
