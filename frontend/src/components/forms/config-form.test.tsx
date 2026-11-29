import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";

import type { RJSFSchema } from "@rjsf/utils";

import { ConfigForm, type ConfigValue, formSchema, formUiSchema, hasKeys } from "./config-form";
import type { ConfigFormContext } from "./form-context";

/** Shaped like the engine's `concat_fields`: two plain keys, one list of fields. */
const CONCAT = {
  $schema: "https://json-schema.org/draft/2020-12/schema",
  title: "ConcatFieldsConfig",
  description: "Config of [`ConcatFields`].",
  type: "object",
  additionalProperties: false,
  properties: {
    target: { type: "string", description: "Name of the new text field." },
    separator: { type: "string", default: "" },
    fields: { type: "array", items: { type: "string" }, "x-smeltd-widget": "fields" },
    memory_mb: { type: "integer", format: "uint32", minimum: 0, default: 256 },
  },
  required: ["target", "fields"],
} as unknown as RJSFSchema;

/** Shaped like `table_input`: an optional connection and a query. */
const QUERY = {
  type: "object",
  $defs: {
    ConnectionRef: { anyOf: [{ type: "string" }, { $ref: "#/$defs/Connection" }], "x-smeltd-widget": "connection" },
    Connection: { type: "object", properties: { host: { type: ["string", "null"] } } },
  },
  properties: {
    connection: { anyOf: [{ $ref: "#/$defs/ConnectionRef" }, { type: "null" }] },
    sql: { type: "string", "x-smeltd-widget": "sql" },
    key: { type: "string", "x-smeltd-widget": "field" },
  },
  required: ["sql"],
} as unknown as RJSFSchema;

/** Suggestions the tests give the special editors. */
const CONTEXT: ConfigFormContext = { fields: ["id", "name"], connections: ["warehouse"], storages: ["lake"], tables: {} };

/** Shaped like `text_file_input`: a file and an optional storage. */
const FILE = {
  type: "object",
  $defs: { StorageRef: { anyOf: [{ type: "string" }, { type: "object" }], "x-smeltd-widget": "storage" } },
  properties: {
    file: { type: "string" },
    storage: { anyOf: [{ $ref: "#/$defs/StorageRef" }, { type: "null" }] },
  },
  required: ["file"],
} as unknown as RJSFSchema;

/** A form that keeps its value, like the canvas does, and reports each edit to `spy`. */
function Harness({ schema, initial, spy }: { schema: RJSFSchema; initial: ConfigValue; spy: (v: ConfigValue) => void }) {
  const [value, setValue] = useState(initial);
  return (
    <ConfigForm
      schema={schema}
      value={value}
      context={CONTEXT}
      onChange={(v) => {
        setValue(v);
        spy(v);
      }}
    />
  );
}

/** Unfolds the optional keys, which start folded when some key is required. */
async function openAdvanced() {
  await userEvent.click(screen.getByRole("button", { name: "Advanced" }));
}

describe("form schema helpers", () => {
  it("drops the engine's own title and description, keeps the rest", () => {
    const shown = formSchema(CONCAT);
    expect(shown.title).toBeUndefined();
    expect(shown.description).toBeUndefined();
    expect(shown.properties).toBe(CONCAT.properties);
    expect(formSchema({}).type).toBe("object");
  });

  it("never renders a submit button", () => {
    expect(formUiSchema(CONCAT)["ui:submitButtonOptions"]).toEqual({ norender: true });
    expect(formUiSchema(CONCAT).fields).toEqual({ "ui:widget": "fields" });
  });

  it("tells a schema with keys from one without", () => {
    expect(hasKeys(CONCAT)).toBe(true);
    expect(hasKeys({ type: "object" })).toBe(false);
    expect(hasKeys({ type: "object", properties: {} })).toBe(false);
  });
});

describe("ConfigForm", () => {
  it("says so when the type has no settings", () => {
    render(<ConfigForm schema={{ type: "object" }} value={{}} onChange={() => {}} />);
    expect(screen.getByText("This type has no settings.")).toBeInTheDocument();
  });

  it("shows the config's values and reports a typed edit as the whole config", async () => {
    const spy = vi.fn();
    render(<Harness schema={CONCAT} initial={{ target: "full", fields: ["first"] }} spy={spy} />);
    const target = screen.getByRole("textbox", { name: /target/ });
    expect(target).toHaveValue("full");
    await userEvent.type(target, "_name");
    expect(spy).toHaveBeenLastCalledWith({ target: "full_name", fields: ["first"] });
  });

  it("writes no default the user didn't set", async () => {
    const spy = vi.fn();
    render(<Harness schema={CONCAT} initial={{ target: "t", fields: [] }} spy={spy} />);
    await userEvent.type(screen.getByRole("textbox", { name: /target/ }), "x");
    const last = spy.mock.lastCall?.[0] as ConfigValue;
    expect(last).not.toHaveProperty("memory_mb");
    expect(last).not.toHaveProperty("separator");
  });

  it("shows errors while typing, without a submit", async () => {
    render(<Harness schema={CONCAT} initial={{ target: "t", fields: ["a"], memory_mb: 1 }} spy={() => {}} />);
    await openAdvanced();
    const memory = screen.getByRole("spinbutton", { name: /memory_mb/ });
    await userEvent.clear(memory);
    await userEvent.type(memory, "-5");
    await waitFor(() => expect(screen.getByText(/must be >= 0/)).toBeInTheDocument());
    expect(screen.queryByRole("button", { name: "Submit" })).not.toBeInTheDocument();
  });

  it("adds and removes fields with the field list", async () => {
    const spy = vi.fn();
    render(<Harness schema={CONCAT} initial={{ target: "t", fields: ["id"] }} spy={spy} />);
    await userEvent.type(screen.getByRole("combobox", { name: /fields/ }), "name{Enter}");
    expect(spy).toHaveBeenLastCalledWith({ target: "t", fields: ["id", "name"] });
    await userEvent.click(screen.getByRole("button", { name: "Remove id" }));
    expect(spy).toHaveBeenLastCalledWith({ target: "t", fields: ["name"] });
  });

  it("edits a connection by name, and a field with suggestions", async () => {
    const spy = vi.fn();
    const { container } = render(<Harness schema={QUERY} initial={{ sql: "SELECT 1" }} spy={spy} />);
    await openAdvanced();
    const connection = screen.getByRole("combobox", { name: /connection/ });
    await userEvent.type(connection, "warehouse");
    expect(spy).toHaveBeenLastCalledWith({ sql: "SELECT 1", connection: "warehouse" });
    await userEvent.clear(connection);
    expect(spy.mock.lastCall?.[0].connection).toBeUndefined();
    await userEvent.type(screen.getByRole("combobox", { name: /key/ }), "id");
    expect(spy.mock.lastCall?.[0]).toMatchObject({ key: "id" });
    const options = [...container.querySelectorAll("datalist option")].map((o) => o.getAttribute("value"));
    expect(options).toEqual(expect.arrayContaining(["warehouse", "id", "name"]));
  });

  it("describes an inline connection instead of editing it", async () => {
    render(<ConfigForm schema={QUERY} value={{ sql: "SELECT 1", connection: { host: "db" } }} context={CONTEXT} onChange={() => {}} />);
    await openAdvanced();
    expect(screen.getByText(/Inline connection, written in the file/)).toBeInTheDocument();
  });

  it("edits a storage by name with the project's storages suggested", async () => {
    const spy = vi.fn();
    const { container } = render(<Harness schema={FILE} initial={{ file: "s3://b/x.csv" }} spy={spy} />);
    await openAdvanced();
    await userEvent.type(screen.getByRole("combobox", { name: /storage/ }), "lake");
    expect(spy).toHaveBeenLastCalledWith({ file: "s3://b/x.csv", storage: "lake" });
    const options = [...container.querySelectorAll("datalist option")].map((o) => o.getAttribute("value"));
    expect(options).toContain("lake");
    expect(options).not.toContain("warehouse");
  });

  it("describes an inline storage instead of editing it", async () => {
    render(<ConfigForm schema={FILE} value={{ file: "x", storage: { type: "s3" } }} context={CONTEXT} onChange={() => {}} />);
    await openAdvanced();
    expect(screen.getByText(/Inline storage, written in the file/)).toBeInTheDocument();
  });

  it("edits a query in the code editor", async () => {
    const spy = vi.fn();
    render(<Harness schema={QUERY} initial={{ sql: "" }} spy={spy} />);
    const editor = screen.getByRole("textbox", { name: /sql/ });
    expect(editor).toHaveAttribute("contenteditable", "true");
    await userEvent.click(editor);
    await userEvent.keyboard("SELECT 2");
    await waitFor(() => expect(spy).toHaveBeenLastCalledWith({ sql: "SELECT 2" }));
  });
});
