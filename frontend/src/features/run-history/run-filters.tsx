"use client";

/**
 * The run list's filters: status, file and schedule, each a select where
 * "Any" clears it. The files are the project's runnable definitions plus
 * the one filtered on (it may be gone from the project but still have
 * runs); the schedules likewise.
 */
import { useQuery } from "@tanstack/react-query";
import { useMemo } from "react";

import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { NativeSelect, NativeSelectOption } from "@/components/ui/native-select";
import { fileTreeQuery } from "@/features/explorer";
import { schedulesQuery } from "@/features/schedules";

import { NO_FILTER, type RunFilter, STATUSES } from "./history";

/** Definition files a run can be of. */
const RUNNABLE = /\.(pipeline|workflow)\.ya?ml$/;

/** `values` sorted, with `current` added when set and missing. */
export function withCurrent(values: readonly string[], current: string | null): string[] {
  const out = new Set(values);
  if (current) out.add(current);
  return [...out].sort();
}

/** Props of {@link RunFilters}. */
export type RunFiltersProps = { filter: RunFilter; onChange: (filter: RunFilter) => void };

/** The three filters and a Clear button while any is set. */
export function RunFilters({ filter, onChange }: RunFiltersProps) {
  const files = useQuery(fileTreeQuery);
  const schedules = useQuery(schedulesQuery);
  const paths = useMemo(
    () => withCurrent((files.data ?? []).filter((f) => f.kind === "file" && RUNNABLE.test(f.path)).map((f) => f.path), filter.path),
    [files.data, filter.path],
  );
  const names = useMemo(() => withCurrent((schedules.data ?? []).map((s) => s.name), filter.schedule), [schedules.data, filter.schedule]);
  const set = filter.status !== null || filter.path !== null || filter.schedule !== null;

  return (
    <div role="group" aria-label="Filter runs" className="flex flex-wrap items-center gap-3 border-b px-4 py-2 text-sm">
      <Label htmlFor="run-status">Status</Label>
      <NativeSelect
        id="run-status"
        size="sm"
        value={filter.status ?? ""}
        onChange={(e) => onChange({ ...filter, status: e.target.value || null })}
      >
        <NativeSelectOption value="">Any</NativeSelectOption>
        {STATUSES.map((s) => (
          <NativeSelectOption key={s.value} value={s.value}>
            {s.label}
          </NativeSelectOption>
        ))}
      </NativeSelect>
      <Label htmlFor="run-file">File</Label>
      <NativeSelect id="run-file" size="sm" value={filter.path ?? ""} onChange={(e) => onChange({ ...filter, path: e.target.value || null })}>
        <NativeSelectOption value="">Any</NativeSelectOption>
        {paths.map((p) => (
          <NativeSelectOption key={p} value={p}>
            {p}
          </NativeSelectOption>
        ))}
      </NativeSelect>
      <Label htmlFor="run-schedule">Schedule</Label>
      <NativeSelect
        id="run-schedule"
        size="sm"
        value={filter.schedule ?? ""}
        onChange={(e) => onChange({ ...filter, schedule: e.target.value || null })}
      >
        <NativeSelectOption value="">Any</NativeSelectOption>
        {names.map((n) => (
          <NativeSelectOption key={n} value={n}>
            {n}
          </NativeSelectOption>
        ))}
      </NativeSelect>
      {set && (
        <Button variant="ghost" size="sm" onClick={() => onChange(NO_FILTER)}>
          Clear
        </Button>
      )}
    </div>
  );
}
