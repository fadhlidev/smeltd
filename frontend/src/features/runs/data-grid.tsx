"use client";

/**
 * A read-only grid of records with typed column headers, for previews and
 * logs. Only the rows in view are in the DOM (spacer rows stand for the
 * rest), so tens of thousands of records scroll smoothly.
 */
import { createColumnHelper, tableFeatures, useTable } from "@tanstack/react-table";
import { useVirtualizer } from "@tanstack/react-virtual";
import { useMemo, useRef } from "react";

import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";

/** One record: field name to JSON value. */
export type GridRecord = Readonly<Record<string, unknown>>;

/** One column of the grid: the field and, when known, its type (shown under the name). */
export type GridColumn = { name: string; type?: string };

/** Core table features only: the grid neither sorts nor filters (the engine decides what comes). */
const features = tableFeatures({});

/** Builds the column definitions. */
const helper = createColumnHelper<typeof features, GridRecord>();

/** Height of one row in pixels (the cells are one line, so it doesn't vary). */
export const ROW_PX = 28;

/** How a value reads in a cell: `null` for null, JSON for lists and objects, else its text. */
export function cellText(value: unknown): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

/** Props of {@link DataGrid}. */
export type DataGridProps = {
  columns: readonly GridColumn[];
  records: readonly GridRecord[];
  /** Accessible name of the grid. */
  label: string;
};

/** The records under `columns`, virtualised in a scroll box that fills its parent. */
export function DataGrid({ columns, records, label }: DataGridProps) {
  const scroller = useRef<HTMLDivElement | null>(null);
  const defs = useMemo(
    () =>
      helper.columns(
        columns.map((c) =>
          helper.accessor((row: GridRecord) => row[c.name], {
            id: c.name,
            header: () => (
              <span className="flex flex-col leading-tight">
                <span>{c.name}</span>
                {c.type && <span className="font-normal text-muted-foreground">{c.type}</span>}
              </span>
            ),
          }),
        ),
      ),
    [columns],
  );
  const data = useMemo(() => [...records], [records]);
  const table = useTable({ features, columns: defs, data });
  const rows = table.getRowModel().rows;
  // The compiler skips this component (the virtualizer's functions can't be memoised): known and fine, it re-renders on scroll anyway.
  // eslint-disable-next-line react-hooks/incompatible-library
  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => scroller.current,
    estimateSize: () => ROW_PX,
    overscan: 10,
  });
  const items = virtualizer.getVirtualItems();
  const before = items.length > 0 ? items[0].start : 0;
  const after = items.length > 0 ? virtualizer.getTotalSize() - items[items.length - 1].end : 0;

  return (
    <div ref={scroller} className="h-full min-h-0 overflow-auto">
      <Table aria-label={label} aria-rowcount={rows.length + 1} className="font-mono text-xs">
        <TableHeader className="sticky top-0 z-10 bg-background">
          {table.getHeaderGroups().map((group) => (
            <TableRow key={group.id}>
              {group.headers.map((header) => (
                <TableHead key={header.id} className="h-auto py-1">
                  <table.FlexRender header={header} />
                </TableHead>
              ))}
            </TableRow>
          ))}
        </TableHeader>
        <TableBody>
          {before > 0 && (
            <tr aria-hidden style={{ height: before }}>
              <td colSpan={columns.length} />
            </tr>
          )}
          {items.map((item) => {
            const row = rows[item.index];
            return (
              <TableRow key={row.id} aria-rowindex={item.index + 2} style={{ height: ROW_PX }}>
                {row.getAllCells().map((cell) => {
                  const value = cell.getValue();
                  return (
                    <TableCell key={cell.id} className={`py-0 ${value === null || value === undefined ? "text-muted-foreground italic" : ""}`}>
                      {cellText(value)}
                    </TableCell>
                  );
                })}
              </TableRow>
            );
          })}
          {after > 0 && (
            <tr aria-hidden style={{ height: after }}>
              <td colSpan={columns.length} />
            </tr>
          )}
        </TableBody>
      </Table>
    </div>
  );
}
