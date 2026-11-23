"use client";

import { useQuery } from "@tanstack/react-query";
import { Search } from "lucide-react";
import { useState } from "react";

import { InputGroup, InputGroupAddon, InputGroupInput } from "@/components/ui/input-group";
import { Skeleton } from "@/components/ui/skeleton";
import { errorMessage } from "@/lib/smeltd/http";

import { catalogQuery, groupCatalog } from "./catalog";
import type { GraphKind } from "./graph";

/** Drag data type carrying a step type from the palette to the canvas. */
export const STEP_MIME = "application/x-smeltd-step";

/**
 * The step types a `kind` definition can use, grouped by category and
 * searchable. Drag one onto the canvas to place it there, or click it (or
 * press Enter) to add it in the middle of the view.
 */
export function Palette({ kind, onPick }: { kind: GraphKind; onPick: (type: string) => void }) {
  const { data, error, isPending } = useQuery(catalogQuery(kind));
  const [search, setSearch] = useState("");
  const noun = kind === "Pipeline" ? "nodes" : "tasks";
  return (
    <nav aria-label={`Palette of ${noun}`} className="flex min-h-0 flex-col gap-2 p-2">
      <InputGroup>
        <InputGroupAddon>
          <Search />
        </InputGroupAddon>
        <InputGroupInput
          type="search"
          aria-label={`Search ${noun}`}
          placeholder={`Search ${noun}`}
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
        <PaletteGroups groups={groupCatalog(data, search)} noun={noun} onPick={onPick} />
      )}
    </nav>
  );
}

/** The matching types by category, or a hint when none match. */
function PaletteGroups({ groups, noun, onPick }: { groups: ReturnType<typeof groupCatalog>; noun: string; onPick: (type: string) => void }) {
  if (groups.length === 0) return <p className="text-sm text-muted-foreground">No {noun} match.</p>;
  return (
    <div className="flex min-h-0 flex-col gap-3 overflow-y-auto">
      {groups.map((g) => (
        <section key={g.label} aria-label={g.label}>
          <h3 className="px-1 pb-1 text-xs font-medium text-muted-foreground uppercase">{g.label}</h3>
          <ul className="flex flex-col">
            {g.entries.map((e) => (
              <li key={e.type}>
                <button
                  type="button"
                  draggable
                  title={e.summary}
                  onDragStart={(ev) => {
                    ev.dataTransfer.setData(STEP_MIME, e.type);
                    ev.dataTransfer.effectAllowed = "copy";
                  }}
                  onClick={() => onPick(e.type)}
                  className="w-full cursor-grab truncate rounded-sm px-1 py-0.5 text-left font-mono text-sm hover:bg-accent hover:text-accent-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                >
                  {e.type}
                </button>
              </li>
            ))}
          </ul>
        </section>
      ))}
    </div>
  );
}
