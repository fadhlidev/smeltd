import { render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { fakeLayout } from "@/test/layout";

import { cellText, DataGrid, ROW_PX } from "./data-grid";

fakeLayout(ROW_PX * 10);

describe("cellText", () => {
  it("reads values the way the grid shows them", () => {
    expect(cellText(null)).toBe("null");
    expect(cellText(undefined)).toBe("null");
    expect(cellText({ a: [1] })).toBe('{"a":[1]}');
    expect(cellText(false)).toBe("false");
    expect(cellText(1.5)).toBe("1.5");
  });
});

describe("DataGrid", () => {
  it("shows typed headers and only the rows in view", () => {
    const records = Array.from({ length: 5000 }, (_, i) => ({ id: i, name: i % 2 ? null : `n${i}` }));
    render(
      <div style={{ height: 300 }}>
        <DataGrid label="Rows" columns={[{ name: "id", type: "Int64" }, { name: "name" }]} records={records} />
      </div>,
    );
    const grid = screen.getByRole("table", { name: "Rows" });
    expect(grid.getAttribute("aria-rowcount")).toBe("5001");
    const header = within(grid).getAllByRole("columnheader");
    expect(header.map((h) => h.textContent)).toEqual(["idInt64", "name"]);
    const rows = within(grid).getAllByRole("row");
    // Header, the 10 rows in view and the overscan below them: never all 5000.
    expect(rows).toHaveLength(1 + 10 + 10);
    expect(within(rows[1]).getAllByRole("cell").map((c) => c.textContent)).toEqual(["0", "n0"]);
    expect(within(rows[2]).getAllByRole("cell").map((c) => c.textContent)).toEqual(["1", "null"]);
    expect(rows[2].getAttribute("aria-rowindex")).toBe("3");
  });

  it("renders nothing but the header without records", () => {
    render(<DataGrid label="Empty" columns={[{ name: "a" }]} records={[]} />);
    expect(within(screen.getByRole("table", { name: "Empty" })).getAllByRole("row")).toHaveLength(1);
  });
});
