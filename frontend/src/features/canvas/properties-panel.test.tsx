import { act, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery, testClient } from "@/test/query";

import { createCanvasStore } from "./canvas-store";
import type { Graph } from "./graph";
import { PropertiesPanel } from "./properties-panel";
import type { CatalogEntry } from "./catalog";
import { entry, NODES } from "./test-utils";

startMswServer();

/** Config schema of the test `table_rows` type: a connection, a query and a field. */
const TABLE_SCHEMA = {
  type: "object",
  properties: {
    connection: { type: "string", "x-smeltd-widget": "connection" },
    sql: { type: "string", "x-smeltd-widget": "sql" },
    key: { type: "string", "x-smeltd-widget": "field" },
  },
} as unknown as CatalogEntry["config_schema"];

/** The catalog: the shared one plus a type with settings. */
const CATALOG = [
  ...NODES,
  entry("table_rows", "Input", { config_schema: TABLE_SCHEMA }),
  entry("sort_rows", "Transform", {
    config_schema: { type: "object", properties: { limit: { type: "integer", minimum: 0 } } } as unknown as CatalogEntry["config_schema"],
  }),
];

/** gen → sort → tab: `tab` reads a table, `sort` has one plain setting. */
const GRAPH: Graph = {
  kind: "Pipeline",
  steps: [
    { id: "gen", type: "generate_rows", entry: { id: "gen", type: "generate_rows" } },
    { id: "sort", type: "sort_rows", entry: { id: "sort", type: "sort_rows", limit: 5 } },
    { id: "tab", type: "table_rows", entry: { id: "tab", type: "table_rows", connection: "wh", sql: "SELECT 1" } },
    { id: "odd", type: "mystery", entry: { id: "odd", type: "mystery" } },
  ],
  links: [
    { from: "gen", to: "sort", port: null, input: null, rest: {} },
    { from: "sort", to: "tab", port: null, input: null, rest: {} },
  ],
  layout: {},
  notes: [],
};

/** The file text the panel samples with. */
const SOURCE = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: []\nlinks: []\n";

/** Serves the catalog and the suggestion sources, recording the `/fields` bodies. */
function serve() {
  const fieldBodies: unknown[] = [];
  server.use(
    http.get(`${API}/nodes`, () => HttpResponse.json(CATALOG)),
    http.get(`${API}/connections`, () => HttpResponse.json({ connections: [{ name: "wh", ok: true }, { name: "lake", ok: true }] })),
    http.post(`${API}/connections/wh/tables`, () =>
      HttpResponse.json({ connection: "wh", tables: [{ schema: "public", table: "orders", columns: [{ name: "id", database_type: "int" }] }] }),
    ),
    http.post(`${API}/fields`, async ({ request }) => {
      fieldBodies.push(await request.json());
      return HttpResponse.json({ node: "sort", known: true, fields: [{ name: "amount", type: "Int64", nullable: false }], steps: [] });
    }),
  );
  return fieldBodies;
}

/** The panel on a store of {@link GRAPH} with `selected` selected. */
function open(selected: string[]) {
  const bodies = serve();
  const store = createCanvasStore(GRAPH, SOURCE);
  store.setState({ selectedSteps: selected });
  const view = renderWithQuery(<PropertiesPanel store={store} />, testClient());
  return { store, bodies, ...view };
}

describe("PropertiesPanel", () => {
  it("asks for a selection", () => {
    open([]);
    expect(screen.getByText("Select a step to edit its settings.")).toBeInTheDocument();
  });

  it("counts a multiple selection", () => {
    open(["gen", "sort"]);
    expect(screen.getByText("2 steps selected.")).toBeInTheDocument();
  });

  it("sends a config edit through the store, as one undoable edit", async () => {
    const { store } = open(["sort"]);
    const limit = await screen.findByRole("spinbutton", { name: /limit/ });
    expect(limit).toHaveValue(5);
    await userEvent.clear(limit);
    await userEvent.type(limit, "9");
    expect(store.getState().graph.steps[1].entry).toEqual({ id: "sort", type: "sort_rows", limit: 9 });
    act(() => {
      while (store.temporal.getState().pastStates.length) store.temporal.getState().undo();
    });
    expect(store.getState().graph).toBe(GRAPH);
  });

  it("says when the type has no settings", async () => {
    open(["gen"]);
    expect(await screen.findByText("This type has no settings.")).toBeInTheDocument();
  });

  it("points unknown types to the file", async () => {
    open(["odd"]);
    expect(await screen.findByText(/Unknown type "mystery"/)).toBeInTheDocument();
  });

  it("suggests the upstream fields, the connections and the tables of the step's connection", async () => {
    const { bodies, container } = open(["tab"]);
    await screen.findByRole("combobox", { name: /key/ });
    await waitFor(() => {
      const options = [...container.querySelectorAll("datalist option")].map((o) => o.getAttribute("value"));
      expect(options).toEqual(expect.arrayContaining(["amount", "wh", "lake"]));
    });
    expect(bodies).toHaveLength(1);
    const body = bodies[0] as { node: string; definition: string; errors: boolean };
    expect(body.node).toBe("sort");
    expect(body.errors).toBe(false);
    // Only what feeds the step runs: not the step itself.
    expect(body.definition).toContain("id: gen");
    expect(body.definition).not.toContain("id: tab");
  });
});
