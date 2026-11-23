import type { RJSFSchema } from "@rjsf/utils";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import fc from "fast-check";
import { describe, expect, it, vi } from "vitest";

import { ConfigForm } from "./config-form";
import { EMPTY_CONTEXT } from "./form-context";
import { splitRequired } from "./object-template";

/** A type with one required key, one optional and a nested object. */
const SCHEMA = {
  type: "object",
  required: ["path"],
  properties: {
    path: { type: "string", title: "path" },
    limit: { type: "integer", title: "limit" },
    options: { type: "object", title: "options", properties: { depth: { type: "integer", title: "depth" } } },
  },
} as unknown as RJSFSchema;

describe("splitRequired", () => {
  it("partitions the properties, each kept once and in order", () => {
    fc.assert(
      fc.property(fc.uniqueArray(fc.string({ maxLength: 3 })), fc.array(fc.string({ maxLength: 3 })), (names, required) => {
        const props = names.map((name) => ({ name }));
        const { main, advanced } = splitRequired(props, required);
        expect([...main, ...advanced]).toHaveLength(props.length);
        expect(main.every((p) => required.includes(p.name))).toBe(true);
        expect(advanced.some((p) => required.includes(p.name))).toBe(false);
        expect(main).toEqual(props.filter((p) => required.includes(p.name)));
      }),
    );
  });

  it("treats a schema without `required` as all optional", () => {
    expect(splitRequired([{ name: "a" }], undefined)).toEqual({ main: [], advanced: [{ name: "a" }] });
  });
});

describe("ConfigObjectTemplate", () => {
  it("shows the required keys and folds the optional ones under Advanced", async () => {
    render(<ConfigForm schema={SCHEMA} value={{ path: "a" }} context={EMPTY_CONTEXT} onChange={vi.fn()} />);
    expect(screen.getByRole("textbox", { name: /path/ })).toBeInTheDocument();
    expect(screen.queryByRole("spinbutton", { name: /limit/ })).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Advanced" }));
    expect(screen.getByRole("spinbutton", { name: /limit/ })).toBeInTheDocument();
    // Nested objects keep the plain layout: no second fold.
    expect(screen.getByRole("spinbutton", { name: /depth/ })).toBeInTheDocument();
    expect(screen.getAllByRole("button", { name: "Advanced" })).toHaveLength(1);
  });

  it("opens Advanced from the start when nothing is required", () => {
    const schema = { ...SCHEMA, required: [] } as RJSFSchema;
    render(<ConfigForm schema={schema} value={{}} context={EMPTY_CONTEXT} onChange={vi.fn()} />);
    expect(screen.getByRole("spinbutton", { name: /limit/ })).toBeInTheDocument();
  });
});
